import pandas as pd
import pytest

from src import validate


def test_all_checks_pass_on_clean_data(clean_frame):
    for check in validate.CHECKS:
        assert check(clean_frame) is None, check.__name__


def test_detects_empty_frame(clean_frame):
    assert validate.check_not_empty(clean_frame.head(0)) is not None


def test_detects_duplicate_keys(clean_frame):
    df = pd.concat([clean_frame, clean_frame.head(2)], ignore_index=True)
    assert validate.check_unique_key(df) is not None


def test_detects_impossible_temperatures(clean_frame):
    df = clean_frame.copy()
    df.loc[0, "temperature_2m_max"] = 95.0
    assert validate.check_temperature_sanity(df) is not None


def test_detects_min_above_max(clean_frame):
    df = clean_frame.copy()
    df.loc[0, "temperature_2m_min"] = df.loc[0, "temperature_2m_max"] + 5
    assert validate.check_temperature_sanity(df) is not None


def test_detects_negative_precipitation(clean_frame):
    df = clean_frame.copy()
    df.loc[0, "precipitation_sum"] = -1.0
    assert validate.check_no_negative_precipitation(df) is not None


def test_detects_missing_city(clean_frame):
    df = clean_frame[clean_frame["city"] != "london"]
    msg = validate.check_all_cities_present(df)
    assert msg is not None and "london" in msg


def test_run_raises_on_bad_data(tmp_path, clean_frame, monkeypatch):
    from src import config

    from deltalake import write_deltalake

    bad = clean_frame.copy()
    bad.loc[0, "temperature_2m_max"] = 200.0
    silver = tmp_path / "silver"
    write_deltalake(str(silver), bad)
    monkeypatch.setattr(config, "SILVER", silver)
    with pytest.raises(validate.DataQualityError):
        validate.run()
