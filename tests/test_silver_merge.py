import pandas as pd
from deltalake import DeltaTable

from src import config, transform


def _mk_silver(monkeypatch, tmp_path, df):
    monkeypatch.setattr(config, "SILVER", tmp_path / "silver")
    transform.upsert_silver(df)


def test_merge_inserts_new_and_updates_existing(tmp_path, monkeypatch, clean_frame):
    _mk_silver(monkeypatch, tmp_path, clean_frame)

    # second batch: one corrected row + one brand-new row
    update = clean_frame.head(1).copy()
    update["temperature_2m_max"] = 55.0
    new = clean_frame.tail(1).copy()
    new["date"] = new["date"] + pd.Timedelta(days=30)
    transform.upsert_silver(pd.concat([update, new], ignore_index=True))

    out = DeltaTable(str(config.SILVER)).to_pandas()
    assert len(out) == len(clean_frame) + 1                     # insert happened
    key = (out["city"] == update.iloc[0]["city"]) & (out["date"] == update.iloc[0]["date"])
    assert out.loc[key, "temperature_2m_max"].iloc[0] == 55.0   # update happened
    assert not out.duplicated(subset=["city", "date"]).any()    # still unique


def test_merge_is_idempotent(tmp_path, monkeypatch, clean_frame):
    _mk_silver(monkeypatch, tmp_path, clean_frame)
    transform.upsert_silver(clean_frame)  # replay the same batch
    out = DeltaTable(str(config.SILVER)).to_pandas()
    assert len(out) == len(clean_frame)
