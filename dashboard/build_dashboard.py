"""Build dashboard/index.html: a self-contained interactive dashboard over the gold tables.

    python scripts/run_local.py            # builds the warehouse
    python dashboard/build_dashboard.py    # exports gold -> JSON -> index.html

On Databricks the same insights are served by the AI/BI dashboard datasets in
sql/dashboards/; this file is the portable, shareable version.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "src"))

from run_local import local_spark  # noqa: E402

STATE_QUARTER_SQL = """
WITH v AS (SELECT state_key, date_key, SUM(txn_count) c, SUM(txn_amount_inr) a
           FROM upi_gold.fact_district_txn GROUP BY 1, 2),
k AS (SELECT f.state_key, f.date_key,
             SUM(CASE WHEN c.category_name = 'P2P' THEN f.txn_count END) p2p,
             SUM(CASE WHEN c.category_name = 'Retail' THEN f.txn_count END) retail,
             SUM(CASE WHEN c.category_name = 'Utility' THEN f.txn_count END) utility
      FROM upi_gold.fact_state_category_txn f JOIN upi_gold.dim_transaction_category c USING (category_key)
      GROUP BY 1, 2)
SELECT s.state_key, d.quarter_seq, v.c, v.a, k.p2p, k.retail, k.utility,
       r.registered_users u, r.registered_merchants m
FROM v JOIN upi_gold.dim_date d USING (date_key) JOIN upi_gold.dim_state s USING (state_key)
LEFT JOIN k USING (state_key, date_key)
LEFT JOIN upi_gold.fact_state_registrations r USING (state_key, date_key)
ORDER BY 1, 2
"""

DISTRICT_QUARTER_SQL = """
SELECT dd.district_key, dd.district_display_name, dd.state_key, d.quarter_seq,
       f.txn_count c, f.txn_amount_inr a, r.registered_merchants m
FROM upi_gold.fact_district_txn f
JOIN upi_gold.dim_date d USING (date_key)
JOIN upi_gold.dim_district dd USING (district_key)
LEFT JOIN upi_gold.fact_district_registrations r USING (district_key, date_key)
"""


def export(spark) -> dict:
    quarters = [r.quarter_label for r in spark.sql(
        "SELECT quarter_label FROM upi_gold.dim_date ORDER BY quarter_seq").collect()]
    states = [[r.state_key, r.state_name, r.state_abbr, r.region] for r in spark.sql(
        "SELECT * FROM upi_gold.dim_state ORDER BY state_key").collect()]
    sq = [[r.state_key, r.quarter_seq, r.c, round(r.a / 1e7, 2), r.p2p, r.retail, r.utility, r.u, r.m]
          for r in spark.sql(STATE_QUARTER_SQL).collect()]
    drows = spark.sql(DISTRICT_QUARTER_SQL).collect()
    dist_index, districts, dq_rows = {}, [], []
    for r in drows:
        if r.district_key not in dist_index:
            dist_index[r.district_key] = len(districts)
            districts.append([r.district_display_name, r.state_key])
        dq_rows.append([dist_index[r.district_key], r.quarter_seq, r.c, round(r.a / 1e7, 3), r.m])
    dq_rows.sort()
    checks = [r.asDict() for r in spark.sql("""
        SELECT category, check_name, severity, status, failed_rows, description
        FROM upi_gold.dq_results WHERE run_id = (SELECT MAX_BY(run_id, run_ts) FROM upi_gold.dq_results)
        ORDER BY CASE status WHEN 'FAIL' THEN 0 WHEN 'WARN' THEN 1 ELSE 2 END, category, check_name""").collect()]
    files = spark.sql("SELECT COUNT(*) n FROM upi_gold.dim_date").first().n
    meta = spark.sql("SELECT (SELECT COUNT(*) FROM upi_bronze.raw_pulse_files) files, "
                     "(SELECT COUNT(*) FROM upi_gold.dim_district) districts").first().asDict()
    return {"quarters": quarters, "states": states, "stateQuarter": sq, "districts": districts,
            "districtQuarter": dq_rows, "dq": checks, "meta": {**meta, "quarters": files}}


def main():
    spark = local_spark()
    spark.sparkContext.setLogLevel("ERROR")
    data = export(spark)
    template = (ROOT / "dashboard" / "template.html").read_text()
    payload = json.dumps(data, separators=(",", ":")).replace("</", "<\\/")
    out = ROOT / "dashboard" / "index.html"
    out.write_text(template.replace("/*__DATA__*/null", payload))
    print(f"wrote {out} ({out.stat().st_size/1e6:.2f} MB)")


if __name__ == "__main__":
    main()
