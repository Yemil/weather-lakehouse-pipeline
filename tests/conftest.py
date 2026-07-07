import datetime as dt

import pandas as pd
import pytest


@pytest.fixture
def clean_frame() -> pd.DataFrame:
    """A small, valid silver-shaped frame covering all configured cities."""
    cities = ["muscat", "dubai", "kochi", "london", "singapore"]
    rows = []
    for city in cities:
        for i in range(3):
            rows.append(
                {
                    "city": city,
                    "date": pd.Timestamp(dt.date(2026, 6, 1) + dt.timedelta(days=i)),
                    "temperature_2m_max": 30.0 + i,
                    "temperature_2m_min": 22.0 + i,
                    "precipitation_sum": 0.5 * i,
                    "windspeed_10m_max": 12.0,
                }
            )
    return pd.DataFrame(rows)
