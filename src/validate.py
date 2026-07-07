"""Validate: data-quality gate between Silver and Gold.

Each check returns an error string on failure, or None.
`run()` raises DataQualityError listing every failed check, so the
Airflow task fails loudly and Gold is never built from bad data.
"""
from __future__ import annotations

import logging

import pandas as pd
from deltalake import DeltaTable

from src import config

log = logging.getLogger(__name__)


class DataQualityError(Exception):
    pass


def check_not_empty(df: pd.DataFrame) -> str | None:
    return None if len(df) else "silver dataset is empty"


def check_unique_key(df: pd.DataFrame) -> str | None:
    dupes = df.duplicated(subset=["city", "date"]).sum()
    return None if dupes == 0 else f"{dupes} duplicate (city,date) rows"


def check_no_null_keys(df: pd.DataFrame) -> str | None:
    nulls = df[["city", "date"]].isna().any(axis=1).sum()
    return None if nulls == 0 else f"{nulls} rows with null business keys"


def check_temperature_sanity(df: pd.DataFrame) -> str | None:
    bad = df[
        (df["temperature_2m_max"] < -60)
        | (df["temperature_2m_max"] > 60)
        | (df["temperature_2m_min"] > df["temperature_2m_max"])
    ]
    return None if bad.empty else f"{len(bad)} rows with impossible temperatures"


def check_no_negative_precipitation(df: pd.DataFrame) -> str | None:
    bad = (df["precipitation_sum"] < 0).sum()
    return None if bad == 0 else f"{bad} rows with negative precipitation"


def check_all_cities_present(df: pd.DataFrame) -> str | None:
    missing = set(config.CITIES) - set(df["city"].unique())
    return None if not missing else f"missing cities: {sorted(missing)}"


CHECKS = [
    check_not_empty,
    check_unique_key,
    check_no_null_keys,
    check_temperature_sanity,
    check_no_negative_precipitation,
    check_all_cities_present,
]


def run() -> None:
    df = DeltaTable(str(config.SILVER)).to_pandas()
    failures = [msg for check in CHECKS if (msg := check(df))]
    for check in CHECKS:
        log.info("%-35s %s", check.__name__, "FAIL" if check(df) else "ok")
    if failures:
        raise DataQualityError("; ".join(failures))
    log.info("all %d data-quality checks passed (%d rows)", len(CHECKS), len(df))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
