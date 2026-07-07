# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Transform → Silver (Delta MERGE)
# MAGIC Cleans bronze and upserts into **silver** with `MERGE` on the
# MAGIC `(city, date)` business key — late or corrected data updates in place.
# MAGIC Cleaning: type casting, dedupe (latest load wins), null-key drop,
# MAGIC negative precipitation clipped to 0.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "weather"
BRONZE = f"{CATALOG}.{SCHEMA}.bronze_daily_weather"
SILVER = f"{CATALOG}.{SCHEMA}.silver_daily_weather"

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER} (
        city STRING,
        date DATE,
        temperature_2m_max DOUBLE,
        temperature_2m_min DOUBLE,
        precipitation_sum DOUBLE,
        windspeed_10m_max DOUBLE
    )
""")

# COMMAND ----------

# Clean + dedupe in a staging view: latest _ingested_at wins per (city, date)
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW silver_staging AS
    WITH ranked AS (
        SELECT
            city,
            to_date(date)                                    AS date,
            CAST(temperature_2m_max AS DOUBLE)               AS temperature_2m_max,
            CAST(temperature_2m_min AS DOUBLE)               AS temperature_2m_min,
            greatest(CAST(precipitation_sum AS DOUBLE), 0.0) AS precipitation_sum,
            CAST(windspeed_10m_max AS DOUBLE)                AS windspeed_10m_max,
            row_number() OVER (
                PARTITION BY city, to_date(date)
                ORDER BY _ingested_at DESC
            ) AS rn
        FROM {BRONZE}
        WHERE city IS NOT NULL AND to_date(date) IS NOT NULL
    )
    SELECT city, date, temperature_2m_max, temperature_2m_min,
           precipitation_sum, windspeed_10m_max
    FROM ranked WHERE rn = 1
""")

# COMMAND ----------

result = spark.sql(f"""
    MERGE INTO {SILVER} AS t
    USING silver_staging AS s
    ON t.city = s.city AND t.date = s.date
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
display(result)  # shows num_affected_rows / num_updated_rows / num_inserted_rows

# COMMAND ----------

# MAGIC %md
# MAGIC Delta keeps an audit trail of every MERGE — try:
# MAGIC ```sql
# MAGIC DESCRIBE HISTORY workspace.weather.silver_daily_weather
# MAGIC ```
