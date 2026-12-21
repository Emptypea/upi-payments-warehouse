# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Ingest raw PhonePe Pulse JSON into a Unity Catalog Volume
# MAGIC Downloads the public [PhonePe/pulse](https://github.com/PhonePe/pulse) repository (CDLA-Permissive-2.0)
# MAGIC and extracts its `data/` folder into `/Volumes/<catalog>/upi_bronze/raw/pulse/`.
# MAGIC Works on serverless and classic compute (needs outbound internet access to github.com).

# COMMAND ----------
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("pulse_ref", "main")  # branch, tag or commit SHA, to pin a snapshot
catalog = dbutils.widgets.get("catalog")
ref = dbutils.widgets.get("pulse_ref")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.upi_bronze")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.upi_bronze.raw")
target = f"/Volumes/{catalog}/upi_bronze/raw/pulse"

# COMMAND ----------
import io, os, shutil, urllib.request, zipfile

url = f"https://codeload.github.com/PhonePe/pulse/zip/{ref}"
with urllib.request.urlopen(url, timeout=300) as r:
    payload = r.read()
print(f"downloaded {len(payload)/1e6:.1f} MB from {url}")

if os.path.exists(target):
    shutil.rmtree(target)
n = 0
with zipfile.ZipFile(io.BytesIO(payload)) as z:
    for m in z.infolist():
        # entries look like pulse-<ref>/data/...; keep only JSON under data/
        parts = m.filename.split("/", 1)
        if m.is_dir() or len(parts) < 2 or not parts[1].startswith("data/") or not parts[1].endswith(".json"):
            continue
        dest = os.path.join(target, parts[1])
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        with z.open(m) as src, open(dest, "wb") as out:
            shutil.copyfileobj(src, out)
        n += 1
print(f"extracted {n:,} JSON files to {target}/data")
