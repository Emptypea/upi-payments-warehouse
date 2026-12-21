# UPI Payments Analytics Warehouse

An end-to-end analytics warehouse on Databricks built from [PhonePe Pulse](https://github.com/PhonePe/pulse), PhonePe's open UPI dataset. It runs semi-structured JSON through a medallion pipeline (bronze → silver → gold) into a star schema, validates it with SQL data-quality checks, and serves BI dashboards.

| Scope (snapshot of 30 Nov 2026, commit `1239e9f`) | |
|---|---|
| Raw JSON files processed | **11,517** (9 datasets: aggregated / map / top × transaction / user / merchant) |
| Quarters | **35** (2018-Q1 → 2026-Q3) |
| States and union territories | **36** |
| Districts | **790** distinct over time (789 present in the latest quarter) |
| Pipeline run time (local, 4 cores) | ~45 s end to end |

![Dashboard](dashboard/screenshot.png)

## Architecture

```
PhonePe/pulse (GitHub)
      │  00_ingest_raw: download a pinned ref and extract to a UC Volume
      ▼
/Volumes/<catalog>/upi_bronze/raw/pulse/data/**.json
      │  01_bronze: spark.read.text(wholetext) + _metadata.file_path
      ▼
BRONZE  upi_bronze.raw_pulse_files    one row per file: raw JSON, path lineage, API status, SHA-256
      │  02_silver: from_json with explicit schemas, explode, clean names, dedupe
      ▼
SILVER  txn_category_quarterly · registrations_quarterly · txn_geo_quarterly
        registrations_geo_quarterly · top_rankings · ref_state · ref_category
      │  03_gold: ordered SQL files in sql/gold/
      ▼
GOLD    dim_date · dim_state · dim_district · dim_transaction_category
        fact_state_category_txn · fact_district_txn · fact_district_registrations · fact_state_registrations
      │  04_data_quality: 26 SQL checks → gold.dq_results (job fails on any error-severity failure)
      ▼
BI      sql/dashboards/*.sql (AI/BI dashboard datasets) · dashboard/index.html (portable dashboard)
```

All logic lives in `src/upi_warehouse/` and `sql/`. The Databricks notebooks are thin wrappers around it, so the same code is unit-tested locally and runs unchanged on Databricks (Delta + Unity Catalog) or local Spark (Parquet).

## Data model (star schema)

```mermaid
erDiagram
    dim_date ||--o{ fact_state_category_txn : date_key
    dim_state ||--o{ fact_state_category_txn : state_key
    dim_transaction_category ||--o{ fact_state_category_txn : category_key
    dim_date ||--o{ fact_district_txn : date_key
    dim_district ||--o{ fact_district_txn : district_key
    dim_state ||--o{ fact_district_txn : state_key
    dim_date ||--o{ fact_district_registrations : date_key
    dim_district ||--o{ fact_district_registrations : district_key
    dim_date ||--o{ fact_state_registrations : date_key
    dim_state ||--o{ fact_state_registrations : state_key
    dim_state ||--o{ dim_district : state_key

    dim_date { int date_key PK "YYYYQ" int year int quarter string quarter_label date quarter_start_date string fiscal_year_label int fiscal_quarter int quarter_seq boolean is_latest_quarter }
    dim_state { int state_key PK string state_slug string state_name string state_abbr string state_type string region }
    dim_district { bigint district_key PK "xxhash64(state|district)" int state_key FK string district_name string state_name string region int first_seen_date_key int last_seen_date_key boolean is_active }
    dim_transaction_category { int category_key PK string category_name string payment_type "P2P / P2M" boolean is_merchant_payment }
    fact_state_category_txn { int date_key FK int state_key FK int category_key FK bigint txn_count }
    fact_district_txn { int date_key FK bigint district_key FK int state_key FK bigint txn_count double txn_amount_inr double avg_txn_value_inr }
    fact_district_registrations { int date_key FK bigint district_key FK int state_key FK bigint registered_users bigint registered_merchants }
    fact_state_registrations { int date_key FK int state_key FK bigint registered_users bigint registered_merchants }
```

### Design decisions

| Decision | Why |
|---|---|
| **Four facts at their natural grain**, not one wide fact | The source publishes the category split only at state level and rupee amounts only at district level. Forcing them into one grain would mean inventing an allocation. |
| **Country-level and state-level "rollup" files stay in silver only** | Loading them into gold facts would double-count. They are kept as the source of truth for reconciliation checks. |
| **Deterministic hash key for districts** | `xxhash64(state_slug, '|', district_name)` is stable across full refreshes and needs no key-mapping table. A uniqueness check guards against collisions. |
| **LEFT JOINs to dimensions in fact builds** | An unmapped state or category becomes a NULL foreign key that the referential-integrity checks catch, instead of rows disappearing silently in an INNER JOIN. |
| **Full-refresh, idempotent writes** | About 11.5k small files fit easily in a full rebuild, which is simpler than incremental MERGE and easy to reason about. A test confirms reruns produce identical output. Auto Loader is the upgrade path if the source grows. |
| **Quarter-grain date dimension with the Indian fiscal year** | Quarterly is the finest grain the source provides. The fiscal year runs April to March, so 2024-Q1 falls in FY2023-24. |
| **State region = Zonal Council grouping** | It's an official grouping. A&N Islands and Lakshadweep sit with the Southern council, where they are special invitees. |

### Assumptions to know when presenting

- **Merchant payment share = (Retail + Utility) ÷ all transactions.** The current Pulse schema has three categories: P2P, Retail, Utility. Utility (recharges and bill payments) is treated as person-to-merchant. Retail-only share is available in `03_category_mix.sql`.
- **Coverage:** figures are PhonePe's UPI volume, not all of UPI in India.
- **Registered users and merchants** are cumulative counts as published.
- **District renames and splits** (for example, the new Kushavati district in Goa) appear as separate districts. `first_seen_date_key` and `last_seen_date_key` on `dim_district` make this visible.

## Data quality (26 checks, `sql/dq/checks.sql`)

Each check is a SQL query that returns the violating rows. Results are appended to `gold.dq_results`, which keeps DQ history and feeds the dashboard. Any failure with severity `error` fails the job.

| Category | Checks |
|---|---|
| Completeness | Every file is a successful API response · every state has data for every quarter · no null measures · category and merchant coverage (warn) |
| Uniqueness | Declared grain of all 4 facts · dimension natural and surrogate keys |
| Referential integrity | Every FK in every fact resolves · every district maps to a state · every source state exists in the reference seed |
| Consistency | Σ districts = state total (map files) · Σ states = India total (aggregated files) · category totals ≈ district totals (two independent sources, 1%) · published top-10 lists equal district facts exactly · Σ district users = state users |
| Validity | Non-negative measures · plausible average transaction value · valid quarter and year · no gaps in the quarter sequence |

**Current result: 24 pass, 2 warnings, 0 failures.** Both warnings are real gaps in the source data, not pipeline bugs:
- 46 state-quarters, mostly small states in 2018–19, have no merchant data.
- Lakshadweep has no Utility row for 2018-Q1.

The tests also prove that the checks catch real defects: inflated district counts, an unknown state, and orphaned foreign keys each make the relevant check fail.

## Key insights (latest quarter: 2026-Q3)

1. **Volume:** 4,037 crore transactions worth ₹45.1 lakh crore in the quarter, up 22.3% YoY. That is ~36× the volume of 2019-Q3.
2. **Merchant payments now dominate:** P2M share rose from 52% (2019-Q4) to 69.4%. UPI has moved from a transfer tool to a checkout tool.
3. **Average ticket size is falling:** ATV peaked at ₹1,907 in 2020-Q3 and has fallen to ₹1,118 (−3.3% YoY). Small-value everyday purchases are driving growth.
4. **Merchant acceptance is spreading out:** the top 10% of districts held ~71% of registered merchants in 2019-Q4 and 43.9% now. Transaction volume is far less concentrated: the top 10 districts hold about 20%.
5. **Geography:** Maharashtra, Karnataka and Telangana together carry ~35% of volume. Bengaluru Urban alone is 5.7%. Telangana leads adoption intensity at ~109 transactions per registered user per quarter.

## Repository layout

```
src/upi_warehouse/   config · bronze · silver · gold · dq · pipeline   (PySpark, reusable)
sql/gold/            star-schema SELECTs, run in filename order
sql/dq/checks.sql    26 annotated data-quality checks
sql/dashboards/      9 BI datasets (KPIs, trends, mix, states, districts, concentration, regions, adoption, DQ)
reference/           seed CSVs: state attributes, category classification
notebooks/           Databricks notebooks 00–05 (source format)
databricks.yml       Asset Bundle: 6-task job (ingest → bronze → silver → gold → DQ → insights)
dashboard/           build_dashboard.py + template.html → index.html (self-contained, interactive)
scripts/run_local.py run the whole pipeline on local Spark
tests/               unit + end-to-end tests on synthetic Pulse-shaped data
```

## Running it

### On Databricks

The simplest route is a Git folder in your workspace:
1. Push this repo to GitHub.
2. In Databricks: **Workspace → Create → Git folder** and point it at the repo.
3. Run `notebooks/00_ingest_raw` through `05_insights` in order, with widget `catalog` = a catalog you can write to. Free Edition uses `workspace`.
4. Build the dashboard: **Dashboards → Create dashboard → Data → Create from SQL**. Paste each file from `sql/dashboards/` as a dataset, replacing `{gold}` with `<catalog>.upi_gold`, then add visualizations.

Or deploy the job with the Databricks CLI:

```bash
databricks bundle deploy -t dev --var catalog=<your_catalog>
```

```bash
databricks bundle run upi_warehouse_pipeline -t dev
```

### Locally (Java 17+ and Python 3.10+)

```bash
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
```

```bash
git clone --depth 1 https://github.com/PhonePe/pulse.git data_raw/pulse
```

```bash
.venv/bin/python scripts/run_local.py
```

```bash
.venv/bin/python dashboard/build_dashboard.py
```

```bash
.venv/bin/python -m pytest -q tests
```

## License and attribution

- **Code:** MIT, see [`LICENSE`](LICENSE).
- **Data:** © PhonePe, published under CDLA-Permissive-2.0. The full text is in [`DATA_LICENSE.md`](DATA_LICENSE.md). This project is not affiliated with or endorsed by PhonePe.
