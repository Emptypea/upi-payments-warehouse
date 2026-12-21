# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze · land raw JSON files with lineage
# MAGIC Thin wrapper: the logic lives in `src/upi_warehouse/` so it is unit-tested and shared with local runs.

# COMMAND ----------
dbutils.widgets.text("catalog", "main")
catalog = dbutils.widgets.get("catalog")

import os, sys
sys.path.insert(0, os.path.abspath("../src"))
from upi_warehouse import bronze
from upi_warehouse.config import Settings
from upi_warehouse.utils import ensure_schemas

s = Settings(raw_path=f"/Volumes/{catalog}/upi_bronze/raw/pulse/data", catalog=catalog, table_format="delta")
ensure_schemas(spark, s)

# COMMAND ----------
result = bronze.run(spark, s)
print(result)
display(spark.sql(f"""SELECT source_family, dataset, geo_level, COUNT(*) AS files, MIN(year) AS first_year, MAX(year) AS last_year
                      FROM {s.table('bronze','raw_pulse_files')} GROUP BY ALL ORDER BY ALL"""))
