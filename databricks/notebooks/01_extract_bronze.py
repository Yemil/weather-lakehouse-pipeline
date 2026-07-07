# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Extract → Bronze
# MAGIC Incrementally lands daily weather from the Open-Meteo archive API into the
# MAGIC **bronze** Delta table. High-water mark = max `date` already in the table
# MAGIC per city, so reruns are idempotent and the first run auto-backfills.

# COMMAND ----------

import datetime as dt

import requests
from pyspark.sql import functions as F

CATALOG = "workspace"          # Free Edition default catalog
SCHEMA = "weather"
BRONZE = f"{CATALOG}.{SCHEMA}.bronze_daily_weather"

CITIES = {
    "muscat":    {"lat": 23.5880, "lon": 58.3829},
    "dubai":     {"lat": 25.2048, "lon": 55.2708},
    "kochi":     {"lat": 9.9312,  "lon": 76.2673},
    "london":    {"lat": 51.5072, "lon": -0.1276},
    "singapore": {"lat": 1.3521,  "lon": 103.8198},
}
DAILY_METRICS = [
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "windspeed_10m_max",
]
BACKFILL_DAYS = 30
API_URL = "https://archive-api.open-meteo.com/v1/archive"

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {BRONZE} (
        date STRING,
        temperature_2m_max DOUBLE,
        temperature_2m_min DOUBLE,
        precipitation_sum DOUBLE,
        windspeed_10m_max DOUBLE,
        city STRING,
        _ingested_at TIMESTAMP
    )
""")

# COMMAND ----------

def existing_max_date(city: str):
    """High-water mark: newest date already landed for this city."""
    row = spark.sql(
        f"SELECT max(date) AS hwm FROM {BRONZE} WHERE city = '{city}'"
    ).first()
    return dt.date.fromisoformat(row.hwm) if row.hwm else None


def fetch(city: str, start: dt.date, end: dt.date):
    coords = CITIES[city]
    resp = requests.get(
        API_URL,
        params={
            "latitude": coords["lat"],
            "longitude": coords["lon"],
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "daily": ",".join(DAILY_METRICS),
            "timezone": "UTC",
        },
        timeout=30,
    )
    resp.raise_for_status()
    daily = resp.json()["daily"]
    rows = list(zip(daily["time"], *[daily[m] for m in DAILY_METRICS]))
    return [(*r, city) for r in rows]

# COMMAND ----------

run_date = dt.date.today() - dt.timedelta(days=2)  # API publishes with ~2-day lag
total = 0

for city in CITIES:
    hwm = existing_max_date(city)
    start = (hwm + dt.timedelta(days=1)) if hwm else run_date - dt.timedelta(days=BACKFILL_DAYS)
    if start > run_date:
        print(f"{city}: up to date (hwm={hwm})")
        continue
    data = fetch(city, start, run_date)
    df = (
        spark.createDataFrame(data, ["date", *DAILY_METRICS, "city"])
        .withColumn("_ingested_at", F.current_timestamp())
    )
    n = df.count()
    df.write.mode("append").saveAsTable(BRONZE)
    total += n
    print(f"{city}: appended {n} rows ({start} -> {run_date})")

print(f"bronze extract complete: {total} rows appended")
