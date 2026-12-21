"""Run the SQL data-quality checks in sql/dq/checks.sql and persist the results.

Results are appended to gold.dq_results (one row per check per run), so DQ
history can be charted on the dashboard. Any failed check with severity
'error' raises DataQualityError after all checks have run.
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from .config import SQL_DIR, Settings
from .utils import split_sql_blocks


class DataQualityError(RuntimeError):
    pass


def run(spark: SparkSession, s: Settings, fail_on_error: bool = True) -> list[dict]:
    text = (SQL_DIR / "dq" / "checks.sql").read_text().format(**s.sql_vars())
    run_id, run_ts = str(uuid.uuid4()), datetime.now(timezone.utc).replace(tzinfo=None)
    results = []
    for meta, sql in split_sql_blocks(text):
        df = spark.sql(sql)
        failed = df.count()
        sample = [r.asDict() for r in df.limit(5).collect()] if failed else []
        results.append({
            "run_id": run_id, "run_ts": run_ts,
            "check_name": meta["name"], "category": meta["category"],
            "severity": meta["severity"], "table_name": meta["table"],
            "description": meta["description"],
            "failed_rows": failed,
            "status": "PASS" if failed == 0 else ("FAIL" if meta["severity"] == "error" else "WARN"),
            "sample_failures": json.dumps(sample, default=str),
        })

    out = spark.createDataFrame(results)
    (out.write.mode("append").format(s.table_format)
        .option("mergeSchema", "true").saveAsTable(s.table("gold", "dq_results")))

    for r in results:
        print(f"[{r['status']:4}] {r['category']:22} {r['check_name']:45} failed_rows={r['failed_rows']}")
    errors = [r for r in results if r["status"] == "FAIL"]
    if errors and fail_on_error:
        raise DataQualityError(f"{len(errors)} data quality check(s) failed: "
                               + ", ".join(r["check_name"] for r in errors))
    return results
