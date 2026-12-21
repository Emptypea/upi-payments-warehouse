-- Transaction mix by category (P2P vs merchant/P2M) per quarter.
SELECT d.quarter_label, d.quarter_seq, c.category_name, c.payment_type,
       SUM(f.txn_count) AS txn_count,
       SUM(f.txn_count) / SUM(SUM(f.txn_count)) OVER (PARTITION BY d.quarter_seq) AS share_of_quarter
FROM {gold}.fact_state_category_txn f
JOIN {gold}.dim_date d USING (date_key)
JOIN {gold}.dim_transaction_category c USING (category_key)
GROUP BY 1, 2, 3, 4
ORDER BY d.quarter_seq, c.category_name
