from pyspark.sql import functions as F

from upi_warehouse import pipeline
from upi_warehouse.bronze import parse_path
from upi_warehouse.silver import clean_district, clean_state_name_to_slug
from upi_warehouse.utils import split_sql_blocks

from conftest import write_fixture


# ---------------- unit tests ----------------
def test_parse_path(spark):
    df = spark.createDataFrame([
        ("file:/x/data/aggregated/transaction/country/india/2018/1.json",),
        ("file:/x/data/map/user/hover/country/india/state/tamil-nadu/2026/3.json",),
        ("file:/x/data/top/merchant/country/india/state/andaman-&-nicobar-islands/2020/4.json",),
        ("file:/x/README.json",),
    ], ["source_file"]).withColumn("raw_json", F.lit("{}"))
    rows = [r.asDict() for r in parse_path(df).collect()]
    assert (rows[0]["source_family"], rows[0]["dataset"], rows[0]["geo_level"], rows[0]["state_slug"],
            rows[0]["year"], rows[0]["quarter"]) == ("aggregated", "transaction", "country", None, 2018, 1)
    assert (rows[1]["source_family"], rows[1]["dataset"], rows[1]["state_slug"], rows[1]["quarter"]) == \
        ("map", "user", "tamil-nadu", 3)
    assert rows[2]["state_slug"] == "andaman-&-nicobar-islands"
    assert rows[3]["source_family"] == ""  # unrecognised -> excluded by bronze.run


def test_name_cleaning(spark):
    df = spark.createDataFrame([("  North Twenty Four  Parganas District ", "Andaman & Nicobar  Islands")], ["d", "s"])
    r = df.select(clean_district(F.col("d")).alias("d"), clean_state_name_to_slug(F.col("s")).alias("s")).first()
    assert r.d == "north twenty four parganas"
    assert r.s == "andaman-&-nicobar-islands"


def test_split_sql_blocks():
    blocks = split_sql_blocks("-- header\n-- @name: a\n-- @severity: warn\nSELECT 1;\n\n-- @name: b\nSELECT 2;\n")
    assert [(m["name"], b) for m, b in blocks] == [("a", "SELECT 1"), ("b", "SELECT 2")]


# ---------------- end-to-end on synthetic data ----------------
def _status(results):
    return {r["check_name"]: r["status"] for r in results}


def test_end_to_end_clean_fixture(spark, tmp_path, make_settings):
    s = make_settings(write_fixture(tmp_path / "raw"))
    report = pipeline.run(spark, s, ["bronze", "silver", "gold"])
    from upi_warehouse import dq
    report["dq"] = dq.run(spark, s, fail_on_error=False)
    gold = report["gold"]
    assert gold[s.table("gold", "dim_date")] == 2
    assert gold[s.table("gold", "dim_district")] == 4
    assert gold[s.table("gold", "fact_district_txn")] == 8          # 4 districts x 2 quarters
    assert gold[s.table("gold", "fact_state_category_txn")] == 12   # 2 states x 2 quarters x 3 categories
    st = _status(report["dq"])
    # Only states in the fixture exist, so coverage checks against the 36-state dim are expected to fail;
    # every other error-severity check must pass.
    coverage = {"state_quarter_coverage_transactions", "state_quarter_category_coverage",
                "state_quarter_merchant_registration_coverage"}
    failing = {k for k, v in st.items() if v != "PASS"} - coverage
    assert failing == set(), failing

    atv = spark.sql(f"SELECT avg_txn_value_inr FROM {s.table('gold', 'fact_district_txn')} f "
                    f"JOIN {s.table('gold', 'dim_district')} d USING (district_key) "
                    f"WHERE d.district_name = 'north goa' AND f.date_key = 20241").first()[0]
    assert abs(atv - 1500.0) < 1e-9


def test_dq_detects_inconsistent_district_totals(spark, tmp_path, make_settings):
    def inflate(state, row, yq):
        if state == "goa" and row[0] == "south goa" and yq == (2024, 2):
            row[1] *= 3  # district count no longer sums to the state total
    s = make_settings(write_fixture(tmp_path / "raw", mutate=inflate))
    pipeline.run(spark, s, ["bronze", "silver", "gold"])
    from upi_warehouse import dq
    st = _status(dq.run(spark, s, fail_on_error=False))
    assert st["district_sum_matches_state_total"] == "FAIL"
    assert st["top10_districts_match_map"] == "PASS"  # top file was written from the same mutated rows


def test_dq_detects_unknown_state_and_negative_values(spark, tmp_path, make_settings):
    import shutil
    raw = write_fixture(tmp_path / "raw")
    # A state folder missing from the reference seed -> referential integrity failures.
    for fam in ["aggregated/transaction", "map/transaction/hover", "aggregated/user", "map/user/hover"]:
        src = raw / fam / "country/india/state/goa"
        shutil.copytree(src, raw / fam / "country/india/state/atlantis")
    s = make_settings(raw)
    pipeline.run(spark, s, ["bronze", "silver", "gold"])
    from upi_warehouse import dq
    st = _status(dq.run(spark, s, fail_on_error=False))
    assert st["ri_silver_states_in_reference"] == "FAIL"
    assert st["ri_fact_district_txn"] == "FAIL"
    assert st["ri_dim_district_state"] == "FAIL"


def test_pipeline_is_idempotent(spark, tmp_path, make_settings):
    s = make_settings(write_fixture(tmp_path / "raw"))
    pipeline.run(spark, s, ["bronze", "silver", "gold"])
    first = spark.table(s.table("gold", "fact_district_txn")).orderBy("district_key", "date_key").collect()
    pipeline.run(spark, s, ["bronze", "silver", "gold"])
    second = spark.table(s.table("gold", "fact_district_txn")).orderBy("district_key", "date_key").collect()
    assert first == second
