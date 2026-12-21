-- fact_district_txn  | grain: district x quarter
-- Source: map/transaction state files (the only source with rupee amounts).
SELECT
  d.date_key,
  xxhash64(t.state_slug, '|', t.district_name)            AS district_key,
  s.state_key,
  t.txn_count,
  t.txn_amount                                            AS txn_amount_inr,
  CASE WHEN t.txn_count > 0 THEN t.txn_amount / t.txn_count END AS avg_txn_value_inr
FROM {silver}.txn_geo_quarterly t
JOIN {gold}.dim_date d       ON d.year = t.year AND d.quarter = t.quarter
LEFT JOIN {gold}.dim_state s ON s.state_slug = t.state_slug
WHERE t.geo_level = 'district'
