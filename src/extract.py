"""Extract: land raw daily weather into the Bronze Delta table (incrementally).

Bronze is an append-only Delta table partitioned by city:
    data/bronze/daily_weather/  (Delta table, partition column: city)

Incremental strategy: the high-water mark is the max `date` already in the
Delta table for each city — each run appends only the missing days, so
reruns are idempotent and the first run performs an automatic backfill.
"""
from __future__ import annotations

import datetime as dt
import logging
import random

import pandas as pd
import requests
from deltalake import DeltaTable, write_deltalake

from src import config

log = logging.getLogger(__name__)


def _bronze_exists() -> bool:
    return (config.BRONZE / "_delta_log").exists()


def existing_max_date(city: str) -> dt.date | None:
    """Return the newest date already landed for a city (the high-water mark)."""
    if not _bronze_exists():
        return None
    table = DeltaTable(str(config.BRONZE))
    df = table.to_pandas(partitions=[("city", "=", city)], columns=["date"])
    if df.empty:
        return None
    return dt.date.fromisoformat(max(df["date"]))


def _fetch_api(city: str, start: dt.date, end: dt.date) -> pd.DataFrame:
    coords = config.CITIES[city]
    resp = requests.get(
        config.API_URL,
        params={
            "latitude": coords["lat"],
            "longitude": coords["lon"],
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "daily": ",".join(config.DAILY_METRICS),
            "timezone": "UTC",
        },
        timeout=30,
    )
    resp.raise_for_status()
    daily = resp.json()["daily"]
    df = pd.DataFrame(daily).rename(columns={"time": "date"})
    df["city"] = city
    return df


def _fetch_synthetic(city: str, start: dt.date, end: dt.date) -> pd.DataFrame:
    """Deterministic fake data so the pipeline runs offline (CI/demo)."""
    rng = random.Random(f"{city}-{start}")
    rows = []
    day = start
    while day <= end:
        base = 18 + rng.uniform(-3, 12)
        rows.append(
            {
                "date": day.isoformat(),
                "temperature_2m_max": round(base + rng.uniform(2, 8), 1),
                "temperature_2m_min": round(base - rng.uniform(2, 8), 1),
                "precipitation_sum": round(max(0.0, rng.gauss(1.5, 3)), 1),
                "windspeed_10m_max": round(rng.uniform(5, 45), 1),
                "city": city,
            }
        )
        day += dt.timedelta(days=1)
    return pd.DataFrame(rows)


def extract_city(city: str, run_date: dt.date | None = None) -> int:
    """Append missing days for one city to Bronze. Returns rows written."""
    run_date = run_date or dt.date.today() - dt.timedelta(days=2)  # API lag
    hwm = existing_max_date(city)
    start = (hwm + dt.timedelta(days=1)) if hwm else run_date - dt.timedelta(days=config.BACKFILL_DAYS)
    if start > run_date:
        log.info("%s already up to date (hwm=%s)", city, hwm)
        return 0

    fetch = _fetch_synthetic if config.OFFLINE else _fetch_api
    df = fetch(city, start, run_date)
    df["_ingested_at"] = pd.Timestamp.utcnow().isoformat()

    write_deltalake(str(config.BRONZE), df, mode="append", partition_by=["city"])
    log.info("%s: appended %d rows to bronze (%s → %s)", city, len(df), start, run_date)
    return len(df)


def run(run_date: dt.date | None = None) -> int:
    """Extract all configured cities. Returns total rows appended."""
    return sum(extract_city(c, run_date) for c in config.CITIES)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
