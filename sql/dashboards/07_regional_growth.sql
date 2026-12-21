-- Annual volume by region (calendar year, complete years only) and growth multiple vs 2019.
WITH y AS (
  SELECT s.region, d.year, SUM(f.txn_count) AS txn_count, COUNT(DISTINCT d.quarter) AS quarters
  FROM {gold}.fact_district_txn f
  JOIN {gold}.dim_date d USING (date_key)
  JOIN {gold}.dim_state s USING (state_key)
  GROUP BY 1, 2
)
SELECT region, year, txn_count,
       txn_count / FIRST_VALUE(CASE WHEN year = 2019 THEN txn_count END, TRUE)
                   OVER (PARTITION BY region ORDER BY year ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
         AS growth_multiple_vs_2019,
       txn_count / SUM(txn_count) OVER (PARTITION BY year) AS share_of_year
FROM y WHERE quarters = 4
ORDER BY region, year
