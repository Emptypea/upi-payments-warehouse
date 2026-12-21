"""Central configuration: where raw data lives and how tables are named.

The same code runs on Databricks (Unity Catalog + Delta) and locally (Spark's
session catalog + Parquet). Only the Settings object changes.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SQL_DIR = PROJECT_ROOT / "sql"
REFERENCE_DIR = PROJECT_ROOT / "reference"


@dataclass(frozen=True)
class Settings:
    # Folder that contains the cloned PhonePe/pulse repository's `data/` dir.
    raw_path: str
    # Unity Catalog catalog name. None = use Spark's default catalog (local runs).
    catalog: Optional[str] = None
    bronze_schema: str = "upi_bronze"
    silver_schema: str = "upi_silver"
    gold_schema: str = "upi_gold"
    # "delta" on Databricks, "parquet" for local Spark without Delta jars.
    table_format: str = "delta"
    # Folder with the seed CSVs (state / category reference data).
    reference_path: str = field(default_factory=lambda: str(REFERENCE_DIR))

    def schema(self, layer: str) -> str:
        name = {"bronze": self.bronze_schema, "silver": self.silver_schema, "gold": self.gold_schema}[layer]
        return f"{self.catalog}.{name}" if self.catalog else name

    def table(self, layer: str, name: str) -> str:
        return f"{self.schema(layer)}.{name}"

    def sql_vars(self) -> dict:
        """Placeholders available inside the .sql files: {bronze}, {silver}, {gold}."""
        return {"bronze": self.schema("bronze"), "silver": self.schema("silver"), "gold": self.schema("gold")}
