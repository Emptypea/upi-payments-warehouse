-- State scorecard for the latest quarter: volume, value, ATV, merchant share, growth, adoption.
WITH latest AS (SELECT MAX(quarter_seq) AS seq FROM {gold}.dim_date),
v AS (
  SELECT f.state_key, d.quarter_seq, SUM(f.txn_count) AS txn_count, SUM(f.txn_amount_inr) AS txn_amount_inr
  FROM {gold}.fact_district_txn f JOIN {gold}.dim_date d USING (date_key) GROUP BY 1, 2
), c AS (
  SELECT f.state_key, d.quarter_seq,
         SUM(CASE WHEN k.is_merchant_payment THEN f.txn_count END) / SUM(f.txn_count) AS merchant_share
  FROM {gold}.fact_state_category_txn f JOIN {gold}.dim_date d USING (date_key)
  JOIN {gold}.dim_transaction_category k USING (category_key) GROUP BY 1, 2
), r AS (
  SELECT f.state_key, d.quarter_seq, registered_users, registered_merchants
  FROM {gold}.fact_state_registrations f JOIN {gold}.dim_date d USING (date_key)
)
SELECT s.state_name, s.region, s.state_type,
       v.txn_count, v.txn_amount_inr, v.txn_amount_inr / v.txn_count AS avg_txn_value_inr,
       v.txn_count / SUM(v.txn_count) OVER () AS share_of_national_volume,
       c.merchant_share,
       v.txn_count / py.txn_count - 1 AS txn_count_yoy,
       v.txn_count / r.registered_users AS txns_per_registered_user,
       1000 * r.registered_merchants / r.registered_users AS merchants_per_1k_users
FROM v
CROSS JOIN latest
JOIN {gold}.dim_state s USING (state_key)
JOIN c  ON c.state_key = v.state_key AND c.quarter_seq = v.quarter_seq
JOIN r  ON r.state_key = v.state_key AND r.quarter_seq = v.quarter_seq
LEFT JOIN v py ON py.state_key = v.state_key AND py.quarter_seq = v.quarter_seq - 4
WHERE v.quarter_seq = latest.seq
ORDER BY v.txn_count DESC
