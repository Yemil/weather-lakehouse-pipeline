"""Airflow DAG: daily incremental weather lakehouse pipeline.

extract -> transform -> validate -> load

- Runs daily; extract only fetches days newer than the bronze
  high-water mark, so backfills and reruns are idempotent.
- validate sits between silver and gold as a hard quality gate.
"""
from __future__ import annotations

import datetime as dt

from airflow.decorators import dag, task

from src import extract, load, transform, validate


@dag(
    dag_id="weather_lakehouse",
    schedule="0 6 * * *",           # 06:00 UTC daily
    start_date=dt.datetime(2026, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": dt.timedelta(minutes=5)},
    tags=["lakehouse", "weather"],
)
def weather_lakehouse():
    @task
    def extract_task() -> int:
        return extract.run()

    @task
    def transform_task(_partitions: int) -> int:
        return transform.run()

    @task
    def validate_task(_rows: int) -> None:
        validate.run()

    @task
    def load_task() -> None:
        load.run()

    loaded = validate_task(transform_task(extract_task()))
    loaded >> load_task()


weather_lakehouse()
