"""Transform: Bronze -> Silver via Delta MERGE (upsert).

Silver is a Delta table keyed on (city, date). Cleaned bronze data is
MERGEd in: existing keys are updated (late/corrected data wins),
new keys are inserted. This is the standard CDC-style upsert pattern.

Cleaning rules:
- enforce dtypes (date -> datetime, metrics -> float)
- drop duplicates on the (city, date) business key, keeping latest load
- drop rows missing the business key
- clip physically impossible precipitation (negative -> 0)
"""
from __future__ import annotations

import logging

import pandas as pd
from deltalake import DeltaTable, write_deltalake

from src import config

log = logging.getLogger(__name__)

SCHEMA = {
    "city": "string",
    "temperature_2m_max": "float64",
    "temperature_2m_min": "float64",
    "precipitation_sum": "float64",
    "windspeed_10m_max": "float64",
}

SILVER_COLUMNS = ["city", "date", *[c for c in SCHEMA if c != "city"]]


def read_bronze() -> pd.DataFrame:
    if not (config.BRONZE / "_delta_log").exists():
        raise FileNotFoundError(f"No bronze Delta table at {config.BRONZE}")
    return DeltaTable(str(config.BRONZE)).to_pandas()


def clean(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    for col, dtype in SCHEMA.items():
        df[col] = df[col].astype(dtype)

    before = len(df)
    if "_ingested_at" in df.columns:
        df = df.sort_values("_ingested_at")  # latest load wins on dedupe
    df = df.dropna(subset=["city", "date"])
    df = df.drop_duplicates(subset=["city", "date"], keep="last")
    df["precipitation_sum"] = df["precipitation_sum"].clip(lower=0)
    log.info("clean: %d -> %d rows", before, len(df))
    return df[SILVER_COLUMNS].sort_values(["city", "date"]).reset_index(drop=True)


def upsert_silver(df: pd.DataFrame) -> None:
    """MERGE cleaned data into the Silver Delta table on (city, date)."""
    silver = str(config.SILVER)
    if not (config.SILVER / "_delta_log").exists():
        write_deltalake(silver, df, mode="overwrite")
        log.info("silver created with %d rows", len(df))
        return
    (
        DeltaTable(silver)
        .merge(
            source=df,
            predicate="t.city = s.city AND t.date = s.date",
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )
    log.info("silver MERGE complete (%d source rows)", len(df))


def run() -> int:
    df = clean(read_bronze())
    upsert_silver(df)
    return len(df)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
