-- fact_state_category_txn  | grain: state x quarter x transaction category
-- Source: aggregated/transaction state files (the only source with a category split).
SELECT
  d.date_key,
  s.state_key,
  c.category_key,
  t.txn_count
FROM {silver}.txn_category_quarterly t
JOIN {gold}.dim_date d                  ON d.year = t.year AND d.quarter = t.quarter
LEFT JOIN {gold}.dim_state s            ON s.state_slug = t.state_slug
LEFT JOIN {gold}.dim_transaction_category c ON c.category_name = t.category
WHERE t.geo_level = 'state'
