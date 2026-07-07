# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Load → Gold
# MAGIC Builds analytics-ready Gold tables from Silver. Gold is fully rebuilt each
# MAGIC run (small aggregates); Delta retains previous versions for time travel.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "weather"
SILVER = f"{CATALOG}.{SCHEMA}.silver_daily_weather"
GOLD_MONTHLY = f"{CATALOG}.{SCHEMA}.gold_city_monthly"
GOLD_EXTREMES = f"{CATALOG}.{SCHEMA}.gold_city_extremes"

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {GOLD_MONTHLY} AS
    SELECT
        city,
        date_trunc('month', date)              AS month,
        round(avg(temperature_2m_max), 2)      AS avg_high_c,
        round(avg(temperature_2m_min), 2)      AS avg_low_c,
        round(sum(precipitation_sum), 1)       AS total_precip_mm,
        round(max(windspeed_10m_max), 1)       AS max_wind_kmh,
        count(*)                               AS days_observed
    FROM {SILVER}
    GROUP BY city, date_trunc('month', date)
""")

spark.sql(f"""
    CREATE OR REPLACE TABLE {GOLD_EXTREMES} AS
    SELECT city,
           max_by(date, temperature_2m_max) AS hottest_day,
           max(temperature_2m_max)          AS hottest_c,
           max_by(date, precipitation_sum)  AS wettest_day,
           max(precipitation_sum)           AS wettest_mm,
           max_by(date, windspeed_10m_max)  AS windiest_day,
           max(windspeed_10m_max)           AS windiest_kmh
    FROM {SILVER}
    GROUP BY city
""")

# COMMAND ----------

display(spark.table(GOLD_MONTHLY).orderBy("city", "month"))

# COMMAND ----------

display(spark.table(GOLD_EXTREMES).orderBy("city"))
