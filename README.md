# Weather Lakehouse Pipeline (Delta Lake)

An end-to-end, incrementally loaded **Delta Lake** pipeline: daily weather for
5 cities is extracted from the [Open-Meteo](https://open-meteo.com/) archive API,
landed in **Bronze → Silver → Gold Delta tables** (medallion architecture),
upserted with **Delta MERGE**, quality-gated with automated validation checks,
aggregated with **DuckDB**, and orchestrated by **Airflow**. Unit tests and an
offline end-to-end run execute on every push via **GitHub Actions**.

![CI](https://github.com/yemil/weather-lakehouse-pipeline/actions/workflows/ci.yml/badge.svg)

## Architecture

```mermaid
flowchart LR
    A[Open-Meteo API] -->|"extract (incremental,\nhigh-water mark)"| B["Bronze\nDelta table (append-only)\npartitioned by city"]
    B -->|"transform + clean\nDelta MERGE upsert\non (city, date)"| S["Silver\nDelta table\ndeduplicated, conformed"]
    S -->|"validate\n6 DQ checks"| V{Quality gate}
    V -->|pass| G["Gold\nDelta tables\nmonthly + extremes"]
    V -->|fail| X[Pipeline fails loudly]

    subgraph Airflow DAG - daily 06:00 UTC
        direction LR
        A & B & S & V & G
    end
```

## Key design decisions

| Concern | Approach |
|---|---|
| **Table format** | All layers are Delta tables (via `deltalake`, the Rust implementation — no Spark needed locally). ACID writes, schema enforcement, and time travel out of the box. Same tables open directly in Databricks / Fabric. |
| **Incremental loads** | Bronze high-water mark = max `date` per city partition. Each run appends only missing days; reruns are idempotent, first run auto-backfills. |
| **Upserts (CDC pattern)** | Silver is maintained with `MERGE ... WHEN MATCHED UPDATE / WHEN NOT MATCHED INSERT` on the `(city, date)` business key — late or corrected data updates in place instead of duplicating. |
| **Data quality gate** | 6 validation checks (uniqueness, null keys, physical sanity, completeness) run *between* Silver and Gold. Any failure raises and stops the DAG — bad data never reaches consumers. |
| **Time travel** | Gold is overwritten each run, but Delta retains previous versions: `DeltaTable(path, version=N)` reproduces any historical state for audit/debug. |
| **Testability** | Pure functions + `OFFLINE=1` synthetic mode make the whole pipeline (including MERGE logic) runnable in CI with no network or secrets. |

## Quickstart

```bash
git clone https://github.com/yemil/weather-lakehouse-pipeline
cd weather-lakehouse-pipeline
make install

# full pipeline against the real API
make run

# or fully offline (synthetic data — same code path CI uses)
OFFLINE=1 make run

make test   # unit tests (16)
make lint   # ruff
```

Delta tables land under `data/`:

```
data/
├── bronze/daily_weather/    # Delta table, partitioned by city, append-only
├── silver/daily_weather/    # Delta table, MERGE-upserted on (city, date)
└── gold/
    ├── city_monthly/        # Delta table: monthly climate aggregates
    └── city_extremes/       # Delta table: hottest/wettest/windiest per city
```

Inspect any table (including history):

```python
from deltalake import DeltaTable
dt = DeltaTable("data/silver/daily_weather")
dt.to_pandas()          # current version
dt.history()            # audit log of every write/merge
DeltaTable("data/silver/daily_weather", version=0).to_pandas()  # time travel
```

## Running with Airflow

```bash
pip install apache-airflow
export AIRFLOW_HOME=$(pwd)/.airflow
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
export PYTHONPATH=$(pwd)
airflow standalone   # UI at http://localhost:8080 — enable `weather_lakehouse`
```

DAG: `extract → transform → validate → load`, daily at 06:00 UTC, 2 retries
with 5-minute backoff.

## Project structure

```
├── dags/weather_pipeline_dag.py   # Airflow orchestration
├── src/
│   ├── config.py                  # paths, cities, settings
│   ├── extract.py                 # API → Bronze Delta (incremental append)
│   ├── transform.py               # Bronze → Silver (clean + Delta MERGE)
│   ├── validate.py                # data-quality gate
│   ├── load.py                    # Silver → Gold (DuckDB aggregates → Delta)
│   └── pipeline.py                # run everything without Airflow
├── tests/                         # 16 unit tests (pytest), incl. MERGE tests
└── .github/workflows/ci.yml       # lint + tests + offline e2e run
```

## Databricks port

The `databricks/` folder contains the same pipeline as native Databricks
notebooks: Unity Catalog managed Delta tables, Spark SQL `MERGE INTO`,
window-function dedupe, and a 4-task **Workflow** with the validation task as
a hard quality gate. Runs on the free Databricks Free Edition — see
[databricks/README.md](databricks/README.md) for the step-by-step setup.

### Deployed and running

| | |
|---|---|
| ![Workflow DAG](docs/img/workflow_dag.png) | ![Workflow schedule](docs/img/workflow_schedule.png) |
| *4-task Workflow run — all green* | *Daily 06:00 schedule with task dependencies* |
| ![MERGE history](docs/img/merge_history.png) | ![Unity Catalog tables](docs/img/catalog_tables.png) |
| *Delta MERGE audit trail on silver (`DESCRIBE HISTORY`)* | *Bronze / Silver / Gold tables in Unity Catalog* |
| ![Lineage](docs/img/lineage.png) | ![Gold results](docs/img/gold_extremes.png) |
| *Automatic lineage: notebooks → tables → job* | *Gold table queried in the SQL editor* |

```
databricks/
├── notebooks/
│   ├── 01_extract_bronze.py      # API → bronze (incremental, HWM from table)
│   ├── 02_transform_silver.py    # staging view + MERGE INTO silver
│   ├── 03_validate_quality.py    # 6 SQL data-quality checks (fails the job)
│   └── 04_load_gold.py           # gold aggregate tables
├── workflow_job.json             # Workflow definition (daily 06:00 UTC)
└── README.md                     # setup guide + local-vs-Databricks notes
```

## Data-quality checks

1. Silver dataset is not empty
2. `(city, date)` business key is unique
3. No null business keys
4. Temperatures physically plausible; min ≤ max
5. No negative precipitation
6. All configured cities present

## License

MIT
