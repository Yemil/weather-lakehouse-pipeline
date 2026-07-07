import pandas as pd

from src.transform import clean


def _raw(rows):
    return pd.DataFrame(rows)


def test_clean_deduplicates_on_business_key(clean_frame):
    raw = pd.concat([clean_frame, clean_frame.head(4)], ignore_index=True)
    out = clean(raw.assign(date=raw["date"].astype(str)))
    assert not out.duplicated(subset=["city", "date"]).any()
    assert len(out) == len(clean_frame)


def test_clean_keeps_latest_duplicate(clean_frame):
    dupe = clean_frame.head(1).copy()
    dupe["temperature_2m_max"] = 99.0  # later load wins
    raw = pd.concat([clean_frame, dupe], ignore_index=True)
    out = clean(raw.assign(date=raw["date"].astype(str)))
    row = out[(out["city"] == dupe.iloc[0]["city"]) & (out["date"] == dupe.iloc[0]["date"])]
    assert row["temperature_2m_max"].iloc[0] == 99.0


def test_clean_drops_null_keys(clean_frame):
    raw = clean_frame.assign(date=clean_frame["date"].astype(str))
    raw.loc[0, "date"] = None
    raw.loc[1, "city"] = None
    out = clean(raw)
    assert len(out) == len(clean_frame) - 2


def test_clean_clips_negative_precipitation(clean_frame):
    raw = clean_frame.assign(date=clean_frame["date"].astype(str))
    raw.loc[0, "precipitation_sum"] = -4.2
    out = clean(raw)
    assert (out["precipitation_sum"] >= 0).all()


def test_clean_enforces_float_dtypes(clean_frame):
    raw = clean_frame.assign(
        date=clean_frame["date"].astype(str),
        temperature_2m_max=clean_frame["temperature_2m_max"].astype(str),
    )
    out = clean(raw)
    assert out["temperature_2m_max"].dtype == "float64"
