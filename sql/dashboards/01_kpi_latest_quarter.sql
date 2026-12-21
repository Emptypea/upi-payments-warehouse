-- Headline KPIs for the latest quarter, with year-over-year change.
WITH q AS (
  SELECT d.date_key, d.quarter_label, d.quarter_seq,
         SUM(f.txn_count) AS txn_count, SUM(f.txn_amount_inr) AS txn_amount_inr
  FROM {gold}.fact_district_txn f JOIN {gold}.dim_date d USING (date_key)
  GROUP BY 1, 2, 3
), m AS (
  SELECT f.date_key,
         SUM(CASE WHEN c.is_merchant_payment THEN f.txn_count END) / SUM(f.txn_count) AS merchant_share
  FROM {gold}.fact_state_category_txn f JOIN {gold}.dim_transaction_category c USING (category_key)
  GROUP BY 1
), r AS (
  SELECT date_key, SUM(registered_users) AS registered_users, SUM(registered_merchants) AS registered_merchants
  FROM {gold}.fact_state_registrations GROUP BY 1
), j AS (
  SELECT q.*, q.txn_amount_inr / q.txn_count AS avg_txn_value_inr, m.merchant_share,
         r.registered_users, r.registered_merchants
  FROM q JOIN m USING (date_key) JOIN r USING (date_key)
)
SELECT cur.quarter_label,
       cur.txn_count, cur.txn_amount_inr, cur.avg_txn_value_inr, cur.merchant_share,
       cur.registered_users, cur.registered_merchants,
       cur.txn_count / prev.txn_count - 1                 AS txn_count_yoy,
       cur.txn_amount_inr / prev.txn_amount_inr - 1       AS txn_amount_yoy,
       cur.avg_txn_value_inr / prev.avg_txn_value_inr - 1 AS atv_yoy,
       cur.merchant_share - prev.merchant_share           AS merchant_share_yoy_pp
FROM j cur JOIN j prev ON prev.quarter_seq = cur.quarter_seq - 4
WHERE cur.quarter_seq = (SELECT MAX(quarter_seq) FROM {gold}.dim_date)
