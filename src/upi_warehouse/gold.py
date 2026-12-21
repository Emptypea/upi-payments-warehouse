"""Gold layer: star schema built from the ordered SQL files in sql/gold/.

Dimension lookups use LEFT JOINs on purpose: an unmapped state or category
shows up as a NULL foreign key that the referential-integrity checks catch,
instead of rows silently disappearing in an INNER JOIN.
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

from .config import SQL_DIR, Settings
from .utils import render_sql, write_table

COMMENTS = {
    "dim_date": "Quarter-grain date dimension with Indian fiscal year attributes",
    "dim_state": "States and union territories",
    "dim_district": "Districts with denormalised state attributes",
    "dim_transaction_category": "Transaction categories with P2P / P2M classification",
    "fact_state_category_txn": "Transaction count, grain state x quarter x category",
    "fact_district_txn": "Transaction count and INR amount, grain district x quarter",
    "fact_district_registrations": "Registered users and merchants, grain district x quarter",
    "fact_state_registrations": "Registered users and merchants, grain state x quarter",
}


def load_seeds(spark: SparkSession, s: Settings) -> None:
    for seed, table in (("state_reference.csv", "ref_state"), ("category_reference.csv", "ref_category")):
        path = os.path.join(s.reference_path, seed)
        df = spark.read.option("header", True).csv(path)
        write_table(df, s, "silver", table, f"Reference seed loaded from {seed}")


def run(spark: SparkSession, s: Settings) -> dict:
    load_seeds(spark, s)
    counts = {}
    for f in sorted((SQL_DIR / "gold").glob("*.sql")):
        name = f.stem.split("_", 1)[1]
        fq = write_table(spark.sql(render_sql(f, s)), s, "gold", name, COMMENTS.get(name))
        counts[fq] = spark.table(fq).count()
    return counts
