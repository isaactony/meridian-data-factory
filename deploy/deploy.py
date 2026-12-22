"""Deploys the project from a Fabric notebook, with the notebook's own identity.

    import requests
    exec(requests.get("https://raw.githubusercontent.com/isaactony/meridian-data-factory/main/deploy/deploy.py").text)
    r = deploy()

Every step is safe to run again. Items are matched by name and updated in place. There are no secrets.
The one manual step is the dataflow's Lakehouse connection, because a notebook token may not read or create
connections. Open df_clean_meridian once and set it. Later deploys read it back and keep it.
"""
import base64
import json
import re
import time
import uuid

import requests

REPO = "isaactony/meridian-data-factory"
WORKSPACE_NAME = "Meridian Data Factory"
LAKEHOUSE, NOTEBOOK, DATAFLOW = "lh_factory", "nb_merge_gold", "df_clean_meridian"
LOAD_PIPELINE, DAILY_PIPELINE = "pl_load_batch", "pl_daily_load"
CLEAN_TABLES = ["clean_customers", "clean_products", "clean_stores", "clean_orders", "clean_order_lines"]
BATCHES_SCHEMA = ("batch string, run_id string, orders bigint, fact_rows bigint, "
                  "net_sales decimal(18,2), loaded_at timestamp")


# ---------------------------------------------------------------- building definitions (no Fabric needed)

def render(text, values):
    """Fills {{NAME}} placeholders, and refuses to deploy a definition that still has one."""
    for key, value in values.items():
        text = text.replace("{{" + key + "}}", value)
    left = re.search(r"\{\{[A-Z_]+\}\}", text)  # Power Query uses {{ too, so only match {{NAME}}
    if left:
        raise ValueError("unfilled placeholder: " + left.group())
    return text


def destination_queries(workspace, lakehouse):
    """The hidden queries that tell the dataflow which Lakehouse table each clean_* query writes to."""
    return "\n\n".join(f'''shared {t}_DataDestination =
let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false]),
  Workspace = Pattern{{[workspaceId = "{workspace}"]}}[Data],
  House = Workspace{{[lakehouseId = "{lakehouse}"]}}[Data],
  Target = House{{[Id = "{t}", ItemKind = "Table"]}}?[Data]?
in
  Target;''' for t in CLEAN_TABLES)


def query_metadata(connections=()):
    def entry(name, **extra):
        return {"queryId": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{REPO}/{name}")), "queryName": name, **extra}
    queries = {n: entry(n, loadEnabled=False) for n in ("fnStage", "fnDate", "fnMoney")}
    for t in CLEAN_TABLES:
        queries[t] = entry(t)
        queries[t + "_DataDestination"] = entry(t + "_DataDestination", isHidden=True, loadEnabled=False)
    return {"formatVersion": "202502", "computeEngineSettings": {"allowFastCopy": True}, "name": DATAFLOW,
            "queryGroups": [], "documentLocale": "en-GB", "queriesMetadata": queries,
            "connections": list(connections), "fastCombine": False, "allowNativeQueries": False}


def notebook_json(code, workspace, lakehouse):
    def cell(src, **metadata):
        return {"cell_type": "code", "metadata": metadata, "outputs": [], "execution_count": None,
                "source": src.splitlines(keepends=True)}
    return {"nbformat": 4, "nbformat_minor": 5, "cells": [
        cell('batch = "2023-2025-history"\nrun_id = "manual"', tags=["parameters"]),
        cell(code), cell("print(run(spark, batch, run_id))")],
        "metadata": {"language_info": {"name": "python"}, "dependencies": {"lakehouse": {
            "default_lakehouse": lakehouse, "default_lakehouse_name": LAKEHOUSE,
            "default_lakehouse_workspace_id": workspace}}}}


def definition(parts, fmt=None):
    out = {"parts": [{"path": p, "payload": base64.b64encode(t.encode()).decode(), "payloadType": "InlineBase64"}
                     for p, t in parts.items()]}
    return {**out, "format": fmt} if fmt else out


# ---------------------------------------------------------------- talking to GitHub and Fabric

def raw(path, ref):
    r = requests.get(f"https://raw.githubusercontent.com/{REPO}/{ref}/{path}", timeout=60)
    r.raise_for_status()
    return r.content.decode("utf-8")


def _bearer():
    return {"Authorization": "Bearer " + notebookutils.credentials.getToken("pbi")}  # noqa: F821 (exists in Fabric)


def finish(response, what):
    """Waits for a long-running call and returns its result, if it has one."""
    if response.status_code >= 300:
        raise RuntimeError(f"{what}: HTTP {response.status_code} {response.text[:400]}")
    if response.status_code != 202:
        return response.json() if response.text else None
    location = response.headers["Location"]
    for _ in range(100):
        time.sleep(3)
        state = requests.get(location, headers=_bearer(), timeout=60).json()
        if state.get("status") == "Failed":
            raise RuntimeError(f"{what}: {state.get('error')}")
        if state.get("status") == "Succeeded":
            result = requests.get(location + "/result", headers=_bearer(), timeout=60)
            return result.json() if result.ok and result.text else None
    raise TimeoutError(what)


class Fabric:
    def __init__(self):
        import sempy.fabric as fabric
        self.client = fabric.FabricRestClient()
        found = [w for w in self.client.get("/v1/workspaces").json()["value"] if w["displayName"] == WORKSPACE_NAME]
        if found:
            self.ws = found[0]["id"]
        else:
            capacity = self.client.get(f"/v1/workspaces/{fabric.get_workspace_id()}").json()["capacityId"]
            self.ws = self.client.post("/v1/workspaces", json={"displayName": WORKSPACE_NAME, "capacityId": capacity}).json()["id"]

    def find(self, kind, name):
        items = self.client.get(f"/v1/workspaces/{self.ws}/items?type={kind}").json()["value"]
        return next((i["id"] for i in items if i["displayName"] == name), None)

    def ensure(self, kind, name, body=None):
        item = self.find(kind, name)
        if item and body:
            finish(self.client.post(f"/v1/workspaces/{self.ws}/items/{item}/updateDefinition", json={"definition": body}), f"update {name}")
        elif not item:
            payload = {"displayName": name, "type": kind, **({"definition": body} if body else {})}
            finish(self.client.post(f"/v1/workspaces/{self.ws}/items", json=payload), f"create {name}")
            for _ in range(20):
                item = self.find(kind, name)
                if item:
                    break
                time.sleep(3)
        print(f"  {kind:<13}{name:<20}{item}")
        return item

    def dataflow_connections(self):
        """The connections someone set in the dataflow editor, so that a deploy does not wipe them."""
        item = self.find("Dataflow", DATAFLOW)
        if not item:
            return []
        got = finish(self.client.post(f"/v1/workspaces/{self.ws}/items/{item}/getDefinition"), "read dataflow")
        part = next(p for p in got["definition"]["parts"] if p["path"] == "queryMetadata.json")
        return json.loads(base64.b64decode(part["payload"])).get("connections") or []

    def run(self, item, job_type="Pipeline", timeout_s=3600, **parameters):
        body = {"executionData": {"parameters": parameters}} if parameters else None
        location = self.client.post(f"/v1/workspaces/{self.ws}/items/{item}/jobs/instances?jobType={job_type}", json=body).headers["Location"]
        started = time.time()
        while time.time() - started < timeout_s:
            time.sleep(10)
            job = requests.get(location, headers=_bearer(), timeout=60).json()
            if job.get("status") in ("Completed", "Failed", "Cancelled", "Deduped"):
                return {"status": job["status"], "seconds": round(time.time() - started), "reason": job.get("failureReason")}
        return {"status": "Timeout", "seconds": timeout_s, "reason": None}


def land(fabric, lakehouse, ref, source="data/landing", batches=None):
    """Drops the CSV files into Files/landing, the way a source system would."""
    tree = requests.get(f"https://api.github.com/repos/{REPO}/git/trees/{ref}?recursive=1", timeout=60).json()["tree"]
    root = f"abfss://{fabric.ws}@onelake.dfs.fabric.microsoft.com/{lakehouse}/Files"
    count = 0
    for path in (t["path"] for t in tree if t["path"].startswith(source + "/") and t["path"].endswith(".csv")):
        batch, name = path[len(source) + 1:].split("/")
        if batches is None or batch in batches:
            notebookutils.fs.put(f"{root}/landing/{batch}/{name}", raw(path, ref), True)  # noqa: F821
            count += 1
    print(f"  landed {count} files from {source}")


def deploy(ref="main", batches=None):
    fabric = Fabric()
    ws = fabric.ws
    lh = fabric.ensure("Lakehouse", LAKEHOUSE)
    root = f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/{lh}"
    notebookutils.fs.put(f"{root}/Files/config/ingest_config.json", raw("config/ingest_config.json", ref), True)  # noqa: F821
    land(fabric, lh, ref, batches=batches)
    # the parent pipeline looks this table up on its very first run, so it has to exist
    batches_table = f"{root}/Tables/etl_batches"
    if not notebookutils.fs.exists(f"{batches_table}/_delta_log"):  # noqa: F821
        spark.createDataFrame([], BATCHES_SCHEMA).write.format("delta").save(batches_table)  # noqa: F821

    connections = fabric.dataflow_connections()
    mashup = render(raw("dataflow/mashup.pq", ref), {
        "WORKSPACE_ID": ws, "LAKEHOUSE_ID": lh, "DESTINATIONS": destination_queries(ws, lh)})
    df = fabric.ensure("Dataflow", DATAFLOW, definition({
        "queryMetadata.json": json.dumps(query_metadata(connections), indent=2), "mashup.pq": mashup}))
    nb = fabric.ensure("Notebook", NOTEBOOK, definition({
        "notebook-content.ipynb": json.dumps(notebook_json(raw("notebooks/merge_gold.py", ref), ws, lh))}, "ipynb"))
    ids = {"WORKSPACE_ID": ws, "LAKEHOUSE_ID": lh, "DATAFLOW_ID": df, "NOTEBOOK_ID": nb}
    for name, key in ((LOAD_PIPELINE, "LOAD_PIPELINE_ID"), (DAILY_PIPELINE, "DAILY_PIPELINE_ID")):
        ids[key] = fabric.ensure("DataPipeline", name, definition({
            "pipeline-content.json": render(raw(f"pipelines/{name}.json", ref), ids)}))
    if not connections:
        print("  NEXT: open df_clean_meridian once and set its Lakehouse connection")
    return {"fabric": fabric, "root": root, **ids}
