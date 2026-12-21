# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Business insights
# MAGIC Runs each dashboard dataset in `sql/dashboards/` and displays it. In Databricks, use the chart
# MAGIC editor on any `display()` output, or paste the same SQL into an AI/BI dashboard dataset.

# COMMAND ----------
dbutils.widgets.text("catalog", "main")
catalog = dbutils.widgets.get("catalog")

import os, sys
sys.path.insert(0, os.path.abspath("../src"))
from upi_warehouse.config import SQL_DIR, Settings
from upi_warehouse.utils import render_sql

s = Settings(raw_path="", catalog=catalog)
queries = {f.stem: render_sql(f, s) for f in sorted((SQL_DIR / "dashboards").glob("*.sql"))}
list(queries)

# COMMAND ----------
# MAGIC %md ## Headline KPIs (latest quarter vs same quarter last year)

# COMMAND ----------
display(spark.sql(queries["01_kpi_latest_quarter"]))

# COMMAND ----------
# MAGIC %md ## National quarterly trend

# COMMAND ----------
display(spark.sql(queries["02_national_quarterly_trend"]))

# COMMAND ----------
# MAGIC %md ## Category mix: P2P vs merchant (P2M) payments

# COMMAND ----------
display(spark.sql(queries["03_category_mix"]))

# COMMAND ----------
# MAGIC %md ## State scorecard and top districts (latest quarter)

# COMMAND ----------
display(spark.sql(queries["04_state_scorecard_latest"]))

# COMMAND ----------
display(spark.sql(queries["05_top_districts_latest"]))

# COMMAND ----------
# MAGIC %md ## Geographic and merchant concentration over time

# COMMAND ----------
display(spark.sql(queries["06_geographic_concentration"]))

# COMMAND ----------
# MAGIC %md ## Regional growth and adoption intensity

# COMMAND ----------
display(spark.sql(queries["07_regional_growth"]))

# COMMAND ----------
display(spark.sql(queries["08_adoption_intensity"]))

# COMMAND ----------
# MAGIC %md ## Data quality status

# COMMAND ----------
display(spark.sql(queries["09_data_quality_status"]))
