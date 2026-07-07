"""Central configuration for the weather lakehouse pipeline."""
from __future__ import annotations

import os
from pathlib import Path

# Repo-relative data lake root (override with DATA_ROOT env var)
DATA_ROOT = Path(os.getenv("DATA_ROOT", Path(__file__).resolve().parents[1] / "data"))

# Delta tables (each path is a Delta table with a _delta_log)
BRONZE = DATA_ROOT / "bronze" / "daily_weather"
SILVER = DATA_ROOT / "silver" / "daily_weather"
GOLD_MONTHLY = DATA_ROOT / "gold" / "city_monthly"
GOLD_EXTREMES = DATA_ROOT / "gold" / "city_extremes"

# Open-Meteo archive API (no key required)
API_URL = "https://archive-api.open-meteo.com/v1/archive"

# Set OFFLINE=1 to generate deterministic synthetic data instead of
# calling the API (used by CI and for offline demos).
OFFLINE = os.getenv("OFFLINE", "0") == "1"

CITIES = {
    "muscat":    {"lat": 23.5880, "lon": 58.3829},
    "dubai":     {"lat": 25.2048, "lon": 55.2708},
    "kochi":     {"lat": 9.9312,  "lon": 76.2673},
    "london":    {"lat": 51.5072, "lon": -0.1276},
    "singapore": {"lat": 1.3521,  "lon": 103.8198},
}

DAILY_METRICS = [
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "windspeed_10m_max",
]

# How many days back the initial backfill goes
BACKFILL_DAYS = int(os.getenv("BACKFILL_DAYS", "30"))
