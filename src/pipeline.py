"""Run the full pipeline locally without Airflow:  python -m src.pipeline"""
from __future__ import annotations

import logging

from src import extract, load, transform, validate

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

if __name__ == "__main__":
    extract.run()
    transform.run()
    validate.run()
    load.run()
    print("pipeline complete ✔")
