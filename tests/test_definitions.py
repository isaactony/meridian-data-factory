"""Checks on the pipeline and dataflow files that Fabric would only report at run time."""
import json
import re
from pathlib import Path

import deploy
import pytest

ROOT = Path(__file__).resolve().parent.parent
PIPELINES = {p.stem: json.loads(p.read_text()) for p in (ROOT / "pipelines").glob("*.json")}
CONFIG = json.loads((ROOT / "config" / "ingest_config.json").read_text())
MASHUP = (ROOT / "dataflow" / "mashup.pq").read_text(encoding="utf-8")


def scopes(activities):
    """Yields every list of sibling activities, including those inside ForEach and If."""
    yield activities
    for a in activities:
        for key in ("activities", "ifTrueActivities", "ifFalseActivities"):
            if key in a["typeProperties"]:
                yield from scopes(a["typeProperties"][key])


@pytest.mark.parametrize("name", PIPELINES)
def test_dependencies_point_at_siblings(name):
    for siblings in scopes(PIPELINES[name]["properties"]["activities"]):
        names = [a["name"] for a in siblings]
        assert len(names) == len(set(names))
        for a in siblings:
            for d in a["dependsOn"]:
                assert d["activity"] in names, f"{a['name']} depends on {d['activity']}"


@pytest.mark.parametrize("name", PIPELINES)
def test_expressions_use_activities_that_exist(name):
    known = {a["name"] for s in scopes(PIPELINES[name]["properties"]["activities"]) for a in s}
    assert set(re.findall(r"activity\('([^']+)'\)", json.dumps(PIPELINES[name]))) <= known


@pytest.mark.parametrize("name", PIPELINES)
def test_copies_and_lookups_retry(name):
    for siblings in scopes(PIPELINES[name]["properties"]["activities"]):
        for a in siblings:
            if a["type"] in ("Copy", "Lookup", "GetMetadata"):
                assert a["policy"]["retry"] >= 1


def test_no_ids_are_hard_coded():
    guid = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
    for text in [json.dumps(p) for p in PIPELINES.values()] + [MASHUP]:
        assert not guid.search(text)


def test_prefixes_cannot_match_each_others_files():
    prefixes = [c["prefix"] for c in CONFIG]
    assert not [(a, b) for a in prefixes for b in prefixes if a != b and b.startswith(a)]


def test_dataflow_reads_every_staging_table_and_writes_every_clean_table():
    assert {c["table"] for c in CONFIG} == set(re.findall(r'= fnStage\("([^"]+)"\)', MASHUP))
    for table in deploy.CLEAN_TABLES:
        assert f"shared {table} =" in MASHUP
        assert f'QueryName = "{table}_DataDestination"' in MASHUP


def test_render_fills_everything_and_leaves_power_query_alone():
    values = {"WORKSPACE_ID": "w", "LAKEHOUSE_ID": "l", "DESTINATIONS": deploy.destination_queries("w", "l")}
    text = deploy.render(MASHUP, values)
    assert '{{"customer_id", Order.Ascending}' in text
    with pytest.raises(ValueError, match="LAKEHOUSE_ID"):
        deploy.render(MASHUP, {"WORKSPACE_ID": "w"})


def test_every_dataflow_query_has_metadata():
    text = MASHUP + deploy.destination_queries("w", "l")
    assert set(re.findall(r"^shared (\w+)", text, re.M)) == set(deploy.query_metadata()["queriesMetadata"])


def test_deploy_keeps_an_existing_connection():
    connection = {"connectionId": "abc", "kind": "Lakehouse", "path": "Lakehouse"}
    assert deploy.query_metadata([connection])["connections"] == [connection]
