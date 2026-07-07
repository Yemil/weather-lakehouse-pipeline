import datetime as dt

from src import config, extract


def test_backfill_then_incremental(tmp_path, monkeypatch):
    """First run backfills; second run only lands the missing day."""
    monkeypatch.setattr(config, "BRONZE", tmp_path / "bronze" / "daily_weather")
    monkeypatch.setattr(config, "OFFLINE", True)
    monkeypatch.setattr(config, "BACKFILL_DAYS", 5)

    d1 = dt.date(2026, 6, 10)
    written = extract.extract_city("muscat", run_date=d1)
    assert written == 6  # backfill window + run day
    assert extract.existing_max_date("muscat") == d1

    # rerun same day: idempotent, nothing new
    assert extract.extract_city("muscat", run_date=d1) == 0

    # next day: exactly one new row
    assert extract.extract_city("muscat", run_date=d1 + dt.timedelta(days=1)) == 1
