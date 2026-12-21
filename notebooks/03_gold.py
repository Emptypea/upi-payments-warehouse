# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold · build the star schema
# MAGIC Thin wrapper: the logic lives in `src/upi_warehouse/` so it is unit-tested and shared with local runs.

# COMMAND ----------
dbutils.widgets.text("catalog", "main")
catalog = dbutils.widgets.get("catalog")

import os, sys
sys.path.insert(0, os.path.abspath("../src"))
from upi_warehouse import gold
from upi_warehouse.config import Settings
from upi_warehouse.utils import ensure_schemas

s = Settings(raw_path=f"/Volumes/{catalog}/upi_bronze/raw/pulse/data", catalog=catalog, table_format="delta")
ensure_schemas(spark, s)

# COMMAND ----------
result = gold.run(spark, s)
print(result)

# COMMAND ----------
# Informational PK/FK constraints (Unity Catalog): documented in the catalog and used by BI tools for joins.
pk = {"dim_date": "date_key", "dim_state": "state_key", "dim_district": "district_key",
      "dim_transaction_category": "category_key"}
for t, col in pk.items():
    spark.sql(f"ALTER TABLE {s.table('gold', t)} ALTER COLUMN {col} SET NOT NULL")
    spark.sql(f"ALTER TABLE {s.table('gold', t)} DROP CONSTRAINT IF EXISTS pk_{t}")
    spark.sql(f"ALTER TABLE {s.table('gold', t)} ADD CONSTRAINT pk_{t} PRIMARY KEY ({col}) NOT ENFORCED")
fks = {"fact_state_category_txn": ["date_key:dim_date", "state_key:dim_state", "category_key:dim_transaction_category"],
       "fact_district_txn": ["date_key:dim_date", "state_key:dim_state", "district_key:dim_district"],
       "fact_district_registrations": ["date_key:dim_date", "state_key:dim_state", "district_key:dim_district"],
       "fact_state_registrations": ["date_key:dim_date", "state_key:dim_state"]}
for t, refs in fks.items():
    for r in refs:
        col, dim = r.split(":")
        name = f"fk_{t}_{col}"
        spark.sql(f"ALTER TABLE {s.table('gold', t)} DROP CONSTRAINT IF EXISTS {name}")
        spark.sql(f"ALTER TABLE {s.table('gold', t)} ADD CONSTRAINT {name} FOREIGN KEY ({col}) "
                  f"REFERENCES {s.table('gold', dim)} NOT ENFORCED")
