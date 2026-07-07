"""Load: Silver -> Gold Delta tables using DuckDB for aggregation.

Gold tables (both Delta):
- city_monthly : per-city monthly climate aggregates
- city_extremes: hottest / wettest / windiest day per city

Gold is fully rebuilt each run (small, deterministic aggregates), written
with mode="overwrite" — Delta keeps previous versions, so gold history
remains queryable via time travel.
"""
from __future__ import annotations

import logging

import duckdb
from deltalake import DeltaTable, write_deltalake

from src import config

log = logging.getLogger(__name__)


def run() -> None:
    silver = DeltaTable(str(config.SILVER)).to_pyarrow_table()
    con = duckdb.connect()
    con.register("silver", silver)

    monthly = con.execute("""
        SELECT
            city,
            date_trunc('month', date) AS month,
            round(avg(temperature_2m_max), 2) AS avg_high_c,
            round(avg(temperature_2m_min), 2) AS avg_low_c,
            round(sum(precipitation_sum), 1)  AS total_precip_mm,
            round(max(windspeed_10m_max), 1)  AS max_wind_kmh,
            count(*)                          AS days_observed
        FROM silver GROUP BY 1, 2 ORDER BY 1, 2
    """).fetch_arrow_table()

    extremes = con.execute("""
        SELECT city,
               arg_max(date, temperature_2m_max) AS hottest_day,
               max(temperature_2m_max)           AS hottest_c,
               arg_max(date, precipitation_sum)  AS wettest_day,
               max(precipitation_sum)            AS wettest_mm,
               arg_max(date, windspeed_10m_max)  AS windiest_day,
               max(windspeed_10m_max)            AS windiest_kmh
        FROM silver GROUP BY city ORDER BY city
    """).fetch_arrow_table()

    write_deltalake(str(config.GOLD_MONTHLY), monthly, mode="overwrite")
    write_deltalake(str(config.GOLD_EXTREMES), extremes, mode="overwrite")
    log.info("gold written: city_monthly (%d rows), city_extremes (%d rows)",
             monthly.num_rows, extremes.num_rows)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
