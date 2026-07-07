# Databricks Port — Setup Guide

The same pipeline as `src/`, running natively on Databricks: Unity Catalog
managed Delta tables, Spark SQL MERGE, and a 4-task Workflow with a
data-quality gate. Works on the **free** Databricks Free Edition.

## 1. Get a workspace (free)

1. Sign up at <https://www.databricks.com/learn/free-edition>
2. Log in — you land in a serverless workspace with a `workspace` catalog
   already set up. No cluster configuration needed.

## 2. Import the notebooks

1. In the left sidebar: **Workspace → your user folder**
2. Click **⋮ (kebab) → Import**
3. Import each file from `databricks/notebooks/` (all four `.py` files —
   Databricks recognizes them as notebooks automatically)

## 3. First run (manual)

Open and run the notebooks in order — each is one pipeline stage:

| Notebook | Stage | What to look at |
|---|---|---|
| `01_extract_bronze` | API → Bronze | prints rows appended per city; rerun it — it appends **0** (idempotent) |
| `02_transform_silver` | Bronze → Silver | the `MERGE` result: inserted vs updated counts |
| `03_validate_quality` | Quality gate | 6 checks; force a failure to see the gate work |
| `04_load_gold` | Silver → Gold | two analytics tables displayed |

Then explore in the SQL editor:

```sql
SELECT * FROM workspace.weather.gold_city_monthly ORDER BY city, month;
DESCRIBE HISTORY workspace.weather.silver_daily_weather;  -- audit trail
SELECT * FROM workspace.weather.silver_daily_weather VERSION AS OF 0;  -- time travel
```

## 4. Create the Workflow (orchestration)

1. Left sidebar: **Jobs & Pipelines → Create → Job**
2. Recreate the 4 tasks per `workflow_job.json`: each task = notebook task
   pointing at the imported notebook, `depends_on` the previous task
   (extract → transform → validate → load)
3. Add the daily 06:00 UTC schedule
4. Click **Run now** and watch the DAG execute

(With the Databricks CLI you can instead run
`databricks jobs create --json @workflow_job.json` after fixing the
notebook paths to your workspace folder.)

## 5. Screenshots for the README

Capture for the repo's main README:
- the Workflow run DAG (4 green tasks)
- `DESCRIBE HISTORY` output on silver (shows MERGE operations)
- a Gold table result

## Interview notes — local vs Databricks differences

| Concern | Local (`src/`) | Databricks (`databricks/`) |
|---|---|---|
| Delta engine | `deltalake` (Rust, delta-rs) | Spark + Unity Catalog managed tables |
| MERGE | `DeltaTable.merge()` Python API | `MERGE INTO` Spark SQL |
| Dedupe | pandas `drop_duplicates` | `row_number() OVER (PARTITION BY ...)` |
| Orchestration | Airflow DAG | Databricks Workflow (job tasks + depends_on) |
| Governance | none (local files) | Unity Catalog (catalog.schema.table, ACLs, lineage) |

Being able to explain *why both exist* (local dev/CI without a cluster vs
production on the platform) is a strong interview answer.
