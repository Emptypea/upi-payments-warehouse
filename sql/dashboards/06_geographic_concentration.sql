-- Concentration of payment volume and merchants across districts over time.
-- top10_district_volume_share : share of national volume in the 10 largest districts
-- top10pct_district_merchant_share : share of registered merchants in the top 10% of districts
-- state_volume_hhi : Herfindahl-Hirschman index of volume across states (0-10,000)
WITH dv AS (
  SELECT f.date_key, f.district_key, f.txn_count,
         ROW_NUMBER() OVER (PARTITION BY f.date_key ORDER BY f.txn_count DESC) AS rk
  FROM {gold}.fact_district_txn f
), vol AS (
  SELECT date_key, SUM(CASE WHEN rk <= 10 THEN txn_count END) / SUM(txn_count) AS top10_district_volume_share
  FROM dv GROUP BY 1
), dm AS (
  SELECT date_key, registered_merchants,
         PERCENT_RANK() OVER (PARTITION BY date_key ORDER BY registered_merchants DESC) AS pr
  FROM {gold}.fact_district_registrations WHERE registered_merchants IS NOT NULL
), mer AS (
  SELECT date_key, SUM(CASE WHEN pr < 0.10 THEN registered_merchants END) / SUM(registered_merchants)
           AS top10pct_district_merchant_share
  FROM dm GROUP BY 1
), st AS (
  SELECT date_key, state_key, SUM(txn_count) AS c FROM {gold}.fact_district_txn GROUP BY 1, 2
), hhi AS (
  SELECT date_key, SUM(POW(100 * c / tot, 2)) AS state_volume_hhi
  FROM (SELECT *, SUM(c) OVER (PARTITION BY date_key) AS tot FROM st) GROUP BY 1
)
SELECT d.quarter_label, vol.top10_district_volume_share, mer.top10pct_district_merchant_share, hhi.state_volume_hhi
FROM {gold}.dim_date d
JOIN vol USING (date_key) JOIN hhi USING (date_key)
LEFT JOIN mer USING (date_key)
ORDER BY d.date_key
