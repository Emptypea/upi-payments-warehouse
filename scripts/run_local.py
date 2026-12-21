"""Run the full pipeline on a local Spark session (Parquet tables in ./spark-warehouse).

    git clone --depth 1 https://github.com/PhonePe/pulse.git data_raw/pulse
    python scripts/run_local.py
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from pyspark.sql import SparkSession  # noqa: E402

from upi_warehouse import pipeline  # noqa: E402
from upi_warehouse.config import Settings  # noqa: E402


def local_spark() -> SparkSession:
    # Hive support + an on-disk Derby metastore make the table catalog persist between runs,
    # like the Unity Catalog metastore on Databricks. Without it, Spark's catalog is in-memory:
    # a second run cannot see earlier tables and fails when it rewrites their folders.
    metastore = ROOT / "metastore_db"
    return (SparkSession.builder.appName("upi-warehouse-local").master("local[*]")
            .config("spark.sql.warehouse.dir", str(ROOT / "spark-warehouse"))
            .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                    f"jdbc:derby:;databaseName={metastore};create=true")
            .config("spark.driver.extraJavaOptions", f"-Dderby.stream.error.file={ROOT / 'derby.log'}")
            .enableHiveSupport()
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate())


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-path", default=str(ROOT / "data_raw" / "pulse" / "data"))
    ap.add_argument("--steps", nargs="*", default=None, help="subset of: bronze silver gold dq")
    args = ap.parse_args()
    spark = local_spark()
    spark.sparkContext.setLogLevel("ERROR")
    s = Settings(raw_path=args.raw_path, table_format="parquet")
    report = pipeline.run(spark, s, args.steps)
    for step, r in report.items():
        if isinstance(r, dict):
            for k, v in r.items():
                print(f"  {step:6} {k:55} {v:>10,}")


if __name__ == "__main__":
    main()
