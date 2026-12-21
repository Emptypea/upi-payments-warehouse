-- dim_date: one row per calendar quarter present in the data (grain = quarter).
-- date_key = YYYYQ (e.g. 20243). Indian fiscal year runs April-March.
WITH q AS (
  SELECT DISTINCT year, quarter FROM {silver}.txn_category_quarterly
  UNION
  SELECT DISTINCT year, quarter FROM {silver}.txn_geo_quarterly
)
SELECT
  CAST(year * 10 + quarter AS INT)                                     AS date_key,
  year,
  quarter,
  CONCAT(year, '-Q', quarter)                                          AS quarter_label,
  make_date(year, (quarter - 1) * 3 + 1, 1)                            AS quarter_start_date,
  last_day(add_months(make_date(year, (quarter - 1) * 3 + 1, 1), 2))   AS quarter_end_date,
  CASE WHEN quarter = 1 THEN year - 1 ELSE year END                    AS fiscal_year_start,
  CONCAT('FY', CASE WHEN quarter = 1 THEN year - 1 ELSE year END, '-',
         LPAD(CAST(MOD(CASE WHEN quarter = 1 THEN year ELSE year + 1 END, 100) AS STRING), 2, '0')) AS fiscal_year_label,
  CASE WHEN quarter = 1 THEN 4 ELSE quarter - 1 END                    AS fiscal_quarter,
  CAST(ROW_NUMBER() OVER (ORDER BY year, quarter) AS INT)              AS quarter_seq,
  (year * 10 + quarter) = MAX(year * 10 + quarter) OVER ()             AS is_latest_quarter
FROM q
