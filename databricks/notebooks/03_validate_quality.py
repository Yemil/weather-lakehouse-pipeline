# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Validate — data-quality gate
# MAGIC Six checks between Silver and Gold. Any failure raises, which fails this
# MAGIC task in the Workflow, so Gold is never built from bad data.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "weather"
SILVER = f"{CATALOG}.{SCHEMA}.silver_daily_weather"

CITIES = ["muscat", "dubai", "kochi", "london", "singapore"]

# COMMAND ----------

checks = {
    "not_empty": f"SELECT count(*) = 0 AS fail FROM {SILVER}",
    "unique_business_key": f"""
        SELECT count(*) > 0 AS fail FROM (
            SELECT city, date FROM {SILVER}
            GROUP BY city, date HAVING count(*) > 1
        )""",
    "no_null_keys": f"""
        SELECT count(*) > 0 AS fail FROM {SILVER}
        WHERE city IS NULL OR date IS NULL""",
    "temperature_sanity": f"""
        SELECT count(*) > 0 AS fail FROM {SILVER}
        WHERE temperature_2m_max < -60 OR temperature_2m_max > 60
           OR temperature_2m_min > temperature_2m_max""",
    "no_negative_precipitation": f"""
        SELECT count(*) > 0 AS fail FROM {SILVER}
        WHERE precipitation_sum < 0""",
    "all_cities_present": f"""
        SELECT count(DISTINCT city) < {len(CITIES)} AS fail FROM {SILVER}
        WHERE city IN ({",".join(f"'{c}'" for c in CITIES)})""",
}

failures = []
for name, sql in checks.items():
    fail = spark.sql(sql).first().fail
    print(f"{name:32s} {'FAIL' if fail else 'ok'}")
    if fail:
        failures.append(name)

if failures:
    raise Exception(f"Data quality gate failed: {failures}")

print(f"all {len(checks)} data-quality checks passed")
