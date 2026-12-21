"""Bronze layer: land every raw JSON file as one row, untouched, plus lineage.

Each row keeps the raw JSON text and the metadata parsed from the file path:
    data/{family}/{dataset}/[hover/]country/india/[state/{slug}/]{year}/{quarter}.json
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Settings
from .utils import write_table

PATH_REGEX = (
    r"data/(aggregated|map|top)/(transaction|user|merchant)/(?:hover/)?"
    r"country/india/(?:state/([^/]+)/)?(\d{4})/(\d)\.json$"
)


def read_raw(spark: SparkSession, raw_path: str) -> DataFrame:
    raw = (
        spark.read.option("wholetext", True)
        .option("recursiveFileLookup", True)
        .option("pathGlobFilter", "*.json")
        .text(raw_path)
        .select(
            F.col("value").alias("raw_json"),
            F.col("_metadata.file_path").alias("source_file"),
            F.col("_metadata.file_size").alias("file_size_bytes"),
        )
    )
    return parse_path(raw)


def parse_path(df: DataFrame) -> DataFrame:
    p = F.col("source_file")
    state = F.regexp_extract(p, PATH_REGEX, 3)

    def as_int(group: int):
        # Guarded cast: unrecognised paths yield NULL instead of an ANSI cast error.
        g = F.regexp_extract(p, PATH_REGEX, group)
        return F.when(g != "", g.cast("int"))
    return (
        df.withColumn("source_family", F.regexp_extract(p, PATH_REGEX, 1))
        .withColumn("dataset", F.regexp_extract(p, PATH_REGEX, 2))
        .withColumn("geo_level", F.when(state == "", F.lit("country")).otherwise(F.lit("state")))
        .withColumn("state_slug", F.when(state == "", F.lit(None)).otherwise(state))
        .withColumn("year", as_int(4))
        .withColumn("quarter", as_int(5))
        .withColumn("api_success", F.get_json_object("raw_json", "$.success").cast("boolean"))
        .withColumn("api_code", F.get_json_object("raw_json", "$.code"))
        .withColumn("response_ts",
                    F.timestamp_millis(F.get_json_object("raw_json", "$.responseTimestamp").cast("bigint")))
        .withColumn("content_hash", F.sha2("raw_json", 256))
        .withColumn("ingested_at", F.current_timestamp())
    )


def run(spark: SparkSession, s: Settings) -> dict:
    df = read_raw(spark, s.raw_path)
    # Files that do not match the expected layout are kept out of the warehouse
    # (and counted) rather than silently mis-parsed.
    bad = df.filter(F.col("source_family") == "").count()
    good = df.filter(F.col("source_family") != "")
    write_table(good, s, "bronze", "raw_pulse_files",
                "One row per PhonePe Pulse JSON file, raw text plus path lineage")
    return {"bronze.raw_pulse_files": spark.table(s.table("bronze", "raw_pulse_files")).count(),
            "unrecognised_paths": bad}
