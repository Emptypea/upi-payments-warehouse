from __future__ import annotations

import re
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from .config import Settings


def ensure_schemas(spark: SparkSession, s: Settings) -> None:
    for layer in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {s.schema(layer)}")


def write_table(df: DataFrame, s: Settings, layer: str, name: str, comment: str | None = None) -> str:
    """Full-refresh write. Idempotent: re-running the pipeline gives the same tables."""
    fq = s.table(layer, name)
    (df.write.mode("overwrite").format(s.table_format)
       .option("overwriteSchema", "true").saveAsTable(fq))
    if comment and s.table_format == "delta":
        spark = df.sparkSession
        spark.sql(f"COMMENT ON TABLE {fq} IS '{comment.replace(chr(39), '')}'")
    return fq


def render_sql(path: Path, s: Settings) -> str:
    return path.read_text().format(**s.sql_vars())


def split_sql_blocks(text: str) -> list[tuple[dict, str]]:
    """Split a file of blocks shaped like

        -- @name: some_name
        -- @key: value
        SELECT ...;

    into (metadata, sql) pairs."""
    blocks = []
    for chunk in re.split(r";\s*(?:\n|$)", text):
        meta = dict(re.findall(r"^--\s*@(\w+):\s*(.+?)\s*$", chunk, flags=re.M))
        body = "\n".join(l for l in chunk.splitlines() if not l.strip().startswith("--")).strip()
        if body:
            blocks.append((meta, body))
    return blocks
