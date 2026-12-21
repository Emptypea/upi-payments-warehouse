# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver · flatten, clean and de-duplicate
# MAGIC Thin wrapper: the logic lives in `src/upi_warehouse/` so it is unit-tested and shared with local runs.

# COMMAND ----------
dbutils.widgets.text("catalog", "main")
catalog = dbutils.widgets.get("catalog")

import os, sys
sys.path.insert(0, os.path.abspath("../src"))
from upi_warehouse import silver
from upi_warehouse.config import Settings
from upi_warehouse.utils import ensure_schemas

s = Settings(raw_path=f"/Volumes/{catalog}/upi_bronze/raw/pulse/data", catalog=catalog, table_format="delta")
ensure_schemas(spark, s)

# COMMAND ----------
result = silver.run(spark, s)
print(result)
