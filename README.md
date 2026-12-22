# Meridian Retail: config-driven pipelines and Dataflow Gen2 in Microsoft Fabric

A daily file load that knows when a file is missing. Meridian Retail drops a folder of CSV files into a lakehouse every day. Two Data Factory pipelines find the new folders, a Dataflow Gen2 cleans them, and a notebook checks each day and merges it into gold.

1. **`pl_daily_load`** compares the folders in `Files/landing` with the `etl_batches` table and loads whatever is new, in date order. It stops at the first day that fails.
2. **`pl_load_batch`** loads one folder. It reads what to expect from a config file, fails by name if a required file is missing, copies the rest in parallel, runs the dataflow, then runs the notebook.
3. **`df_clean_meridian`** (Dataflow Gen2) fixes dates, prices, regions, duplicates and blank categories.
4. **`nb_merge_gold`** applies the quality gate and merges into the gold tables. A rerun changes nothing.

Gold matches an independent plain-Python calculation to the penny.

![Architecture](images/00_architecture.png)

## What is in the repo

| Path | What it is |
| --- | --- |
| `config/ingest_config.json` | Which files to expect, which are required, and the staging table each one feeds. |
| `pipelines/*.json` | The two pipelines, with `{{PLACEHOLDERS}}` instead of workspace and item IDs. |
| `dataflow/mashup.pq` | The Power Query code of the dataflow. |
| `notebooks/merge_gold.py` | The quality gate and the merges. |
| `deploy/deploy.py` | Creates or updates everything from a Fabric notebook, with the notebook's own identity. |
| `data/landing/` | Three years of history and five daily folders. The 4 January folder has no `order_lines.csv`. |
| `data/late/` | The missing 4 January file, for the recovery. |
| `tests/` | Pipeline and dataflow checks, Spark tests of the gold logic, and the independent reference calculation. |

## Run it

In any Fabric notebook on a workspace with capacity:

```python
import requests
exec(requests.get("https://raw.githubusercontent.com/isaactony/meridian-data-factory/main/deploy/deploy.py").text)
r = deploy()
```

Then open `df_clean_meridian` once, choose **Configure connection** for the source and for the destination, and save. A notebook token may not create connections, so this is the one manual step. Later deploys read the connection back and keep it.

```python
f = r["fabric"]
print(f.run(r["DAILY_PIPELINE_ID"]))                    # loads history and 1 to 3 January, then stops at the 4th
land(f, r["LAKEHOUSE_ID"], "main", source="data/late")  # the missing file turns up
print(f.run(r["DAILY_PIPELINE_ID"]))                    # loads the 4th and the 5th
```

`deploy()` is safe to run again. Items are matched by name and updated in place.

## Adding a file

Add a line to `config/ingest_config.json` and the file is copied to its staging table on the next run. The pipeline does not change. Cleaning it and using it in gold still needs a query in the dataflow and a few lines in the notebook.

## Results

Measured on Fabric with the data in this repo.

| Run | What happened | Time |
| --- | --- | --- |
| `pl_load_batch`, 2023 to 2025 history | 52,844 orders and 104,941 raw order lines loaded | 3 min 46 s |
| `pl_daily_load`, five folders waiting | 1 to 3 January loaded, 4 January failed by name, 5 January skipped | 12 min 37 s |
| `pl_daily_load`, after the file arrived | 4 and 5 January loaded | 8 min 5 s |
| `pl_daily_load`, nothing waiting | Nothing loaded | 30 s |
| `pl_load_batch`, 5 January a second time | No total changed | 3 min 22 s |

Gold after the recovery, equal to `tests/reference.py` in every column:

| Year | Orders | Lines | Net sales | Gross profit |
| --- | ---: | ---: | ---: | ---: |
| 2023 | 14,436 | 28,551 | 7,894,233.03 | 2,832,212.62 |
| 2024 | 16,769 | 33,079 | 9,512,768.32 | 3,419,765.54 |
| 2025 | 19,450 | 38,532 | 10,745,565.22 | 3,670,516.02 |
| 2026 | 300 | 610 | 439,359.00 | 169,900.36 |

**The child pipeline**

![pl_load_batch](images/02_pl_load_batch.png)

**The history run**

![Gantt view of the history run](images/07_history_run_gantt.png)

**The day a file was missing**

![The stopped run](images/10_stopped_run.png)

![The error names the day and the file](images/11_error_message.png)

**The recovery**

![The recovered run](images/12_recovered_run.png)

## Things I learned

* **A sequential ForEach does not stop on failure.** It carries on with the next item. `pl_daily_load` saves the name of the failed day in a variable, and later days check it before doing anything.
* **A caught failure still has to be reported.** Handling an error inside a pipeline can leave the parent green, so it ends with a Fail activity that names the day.
* **Overwriting a table is not one step.** I opened a staging table while a copy was replacing it and saw zero rows. The dataflow only starts after every copy has finished.
* **Read the Delta files, not the SQL endpoint.** The dataflow uses `EnableFolding = false`, because the SQL analytics endpoint can lag behind a copy that finished seconds ago.
* **Dataflow connections do not travel with the code.** The definition can be deployed from Git, but the connection has to be set by a person the first time.

## CI

GitHub Actions runs `ruff`, checks that the pipelines have no broken dependencies or hard-coded IDs, and runs the gold logic on the real files in a local Spark session.
