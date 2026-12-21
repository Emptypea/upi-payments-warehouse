"""Orchestrates bronze -> silver -> gold -> data quality."""
from __future__ import annotations

import time

from pyspark.sql import SparkSession

from . import bronze, dq, gold, silver
from .config import Settings
from .utils import ensure_schemas

STEPS = {"bronze": bronze.run, "silver": silver.run, "gold": gold.run, "dq": dq.run}


def run(spark: SparkSession, s: Settings, steps: list[str] | None = None) -> dict:
    ensure_schemas(spark, s)
    report = {}
    for step in steps or list(STEPS):
        t0 = time.time()
        report[step] = STEPS[step](spark, s)
        print(f"== {step} finished in {time.time() - t0:.1f}s")
    return report
