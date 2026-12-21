"""Silver layer: flatten the semi-structured JSON into typed, cleaned, de-duplicated tables.

Five silver tables, one per JSON shape:
    txn_category_quarterly       aggregated/transaction   (country & state level, per category)
    registrations_quarterly      aggregated/user|merchant (country & state level)
    txn_geo_quarterly            map/transaction          (country file -> state rows, state file -> district rows)
    registrations_geo_quarterly  map/user|merchant        (same, for registered users / merchants)
    top_rankings                 top/*                    (published top-10 lists, used for reconciliation)
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Settings
from .utils import write_table

METRIC = "struct<type:string,count:bigint,amount:double>"
SCHEMAS = {
    "agg_txn": f"struct<transactionData:array<struct<name:string,paymentInstruments:array<{METRIC}>>>>",
    "agg_reg": "struct<aggregated:struct<registeredCount:bigint>>",
    "map_txn": f"struct<hoverDataList:array<struct<name:string,metric:array<{METRIC}>>>>",
    "map_reg": "struct<hoverData:map<string,struct<registeredCount:bigint>>>",
    "top_txn": f"struct<states:array<struct<entityName:string,metric:{METRIC}>>,"
               f"districts:array<struct<entityName:string,metric:{METRIC}>>>",
    "top_reg": "struct<states:array<struct<name:string,registeredCount:bigint>>,"
               "districts:array<struct<name:string,registeredCount:bigint>>>",
}

KEYS = ["year", "quarter"]


# ---------- cleaning helpers ----------
def clean_state_name_to_slug(c: Column) -> Column:
    """'Andaman & Nicobar Islands ' -> 'andaman-&-nicobar-islands' (matches folder slugs)."""
    return F.regexp_replace(F.lower(F.trim(c)), r"\s+", "-")


def clean_district(c: Column) -> Column:
    """'North Twenty Four Parganas District' -> 'north twenty four parganas'."""
    c = F.regexp_replace(F.lower(F.trim(c)), r"\s+", " ")
    return F.trim(F.regexp_replace(c, r"\s+district$", ""))


def _bronze(spark: SparkSession, s: Settings, family: str, datasets: list[str]) -> DataFrame:
    return (spark.table(s.table("bronze", "raw_pulse_files"))
            .filter((F.col("source_family") == family) & F.col("dataset").isin(datasets)))


def _payload(df: DataFrame, schema_key: str) -> DataFrame:
    return df.withColumn("d", F.from_json(F.get_json_object("raw_json", "$.data"), SCHEMAS[schema_key]))


def _total_metric(metrics: Column) -> Column:
    """Pick the TOTAL metric from an array of metrics (the only type currently published)."""
    return F.filter(metrics, lambda m: F.upper(m["type"]) == "TOTAL")[0]


# ---------- builders ----------
def build_txn_category(spark, s) -> DataFrame:
    df = _payload(_bronze(spark, s, "aggregated", ["transaction"]), "agg_txn")
    return (df.select("geo_level", "state_slug", *KEYS, "source_file",
                      F.explode("d.transactionData").alias("t"))
            .select("geo_level", "state_slug", *KEYS,
                    F.trim(F.col("t.name")).alias("category"),
                    _total_metric(F.col("t.paymentInstruments")).alias("m"), "source_file")
            .select("geo_level", "state_slug", *KEYS, "category",
                    F.col("m.count").alias("txn_count"), F.col("m.amount").alias("txn_amount"), "source_file")
            .filter(F.col("category").isNotNull())
            .dropDuplicates(["geo_level", "state_slug", *KEYS, "category"]))


def build_registrations(spark, s) -> DataFrame:
    df = _payload(_bronze(spark, s, "aggregated", ["user", "merchant"]), "agg_reg")
    return (df.select(F.col("dataset").alias("entity_type"), "geo_level", "state_slug", *KEYS,
                      F.col("d.aggregated.registeredCount").alias("registered_count"), "source_file")
            .dropDuplicates(["entity_type", "geo_level", "state_slug", *KEYS]))


def build_txn_geo(spark, s) -> DataFrame:
    """Country-level map file lists states; state-level file lists districts."""
    df = _payload(_bronze(spark, s, "map", ["transaction"]), "map_txn")
    rows = df.select(F.col("geo_level").alias("parent_level"), F.col("state_slug").alias("parent_state"),
                     *KEYS, "source_file", F.explode("d.hoverDataList").alias("h"))
    is_country = F.col("parent_level") == "country"
    m = _total_metric(F.col("h.metric"))
    return (rows.select(
                F.when(is_country, "state").otherwise("district").alias("geo_level"),
                F.when(is_country, clean_state_name_to_slug(F.col("h.name")))
                 .otherwise(F.col("parent_state")).alias("state_slug"),
                F.when(is_country, F.lit(None)).otherwise(clean_district(F.col("h.name"))).alias("district_name"),
                *KEYS, m["count"].alias("txn_count"), m["amount"].alias("txn_amount"), "source_file")
            .filter(F.col("state_slug").isNotNull())
            .dropDuplicates(["geo_level", "state_slug", "district_name", *KEYS]))


def build_registrations_geo(spark, s) -> DataFrame:
    df = _payload(_bronze(spark, s, "map", ["user", "merchant"]), "map_reg")
    rows = df.select(F.col("dataset").alias("entity_type"), F.col("geo_level").alias("parent_level"),
                     F.col("state_slug").alias("parent_state"), *KEYS, "source_file",
                     F.explode("d.hoverData").alias("name", "v"))
    is_country = F.col("parent_level") == "country"
    return (rows.select(
                "entity_type",
                F.when(is_country, "state").otherwise("district").alias("geo_level"),
                F.when(is_country, clean_state_name_to_slug(F.col("name")))
                 .otherwise(F.col("parent_state")).alias("state_slug"),
                F.when(is_country, F.lit(None)).otherwise(clean_district(F.col("name"))).alias("district_name"),
                *KEYS, F.col("v.registeredCount").alias("registered_count"), "source_file")
            .dropDuplicates(["entity_type", "geo_level", "state_slug", "district_name", *KEYS]))


def build_top_rankings(spark, s) -> DataFrame:
    txn = _payload(_bronze(spark, s, "top", ["transaction"]), "top_txn")
    reg = _payload(_bronze(spark, s, "top", ["user", "merchant"]), "top_reg")
    base = ["dataset", F.col("geo_level").alias("scope_level"), F.col("state_slug").alias("scope_state"), *KEYS]

    def explode_ranked(df, arr, name_col, value_col, amount_col, entity_level):
        return (df.select(*base, F.posexplode_outer(arr).alias("pos", "e"))
                .filter(F.col("e").isNotNull())
                .select("dataset", "scope_level", "scope_state", *KEYS,
                        F.lit(entity_level).alias("entity_level"),
                        (F.col("pos") + 1).alias("rank"),
                        F.col(f"e.{name_col}").alias("entity_name"),
                        F.col(f"e.{value_col}").alias("metric_value"),
                        (F.col(f"e.{amount_col}") if amount_col else F.lit(None).cast("double")).alias("txn_amount")))

    parts = [
        explode_ranked(txn, "d.states", "entityName", "metric.count", "metric.amount", "state"),
        explode_ranked(txn, "d.districts", "entityName", "metric.count", "metric.amount", "district"),
        explode_ranked(reg, "d.states", "name", "registeredCount", None, "state"),
        explode_ranked(reg, "d.districts", "name", "registeredCount", None, "district"),
    ]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    is_state = F.col("entity_level") == "state"
    return (out.withColumn("state_slug", F.when(is_state, clean_state_name_to_slug(F.col("entity_name")))
                                          .otherwise(F.col("scope_state")))
               .withColumn("district_name", F.when(is_state, F.lit(None))
                                             .otherwise(clean_district(F.col("entity_name"))))
               .drop("entity_name"))


TABLES = {
    "txn_category_quarterly": (build_txn_category, "Quarterly transaction counts by category (state & country level)"),
    "registrations_quarterly": (build_registrations, "Quarterly registered users / merchants (state & country level)"),
    "txn_geo_quarterly": (build_txn_geo, "Quarterly transaction count & amount by state and district (map files)"),
    "registrations_geo_quarterly": (build_registrations_geo, "Registered users / merchants by state and district"),
    "top_rankings": (build_top_rankings, "Published top-10 rankings, used for cross-source reconciliation"),
}


def run(spark: SparkSession, s: Settings) -> dict:
    counts = {}
    for name, (builder, comment) in TABLES.items():
        fq = write_table(builder(spark, s), s, "silver", name, comment)
        counts[fq] = spark.table(fq).count()
    return counts
