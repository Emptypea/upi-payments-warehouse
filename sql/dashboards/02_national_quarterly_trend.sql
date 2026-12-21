-- National quarterly volume, value, ATV and YoY growth.
WITH q AS (
  SELECT d.date_key, d.quarter_label, d.quarter_seq, d.fiscal_year_label,
         SUM(f.txn_count) AS txn_count, SUM(f.txn_amount_inr) AS txn_amount_inr
  FROM {gold}.fact_district_txn f JOIN {gold}.dim_date d USING (date_key)
  GROUP BY 1, 2, 3, 4
)
SELECT quarter_label, fiscal_year_label, txn_count, txn_amount_inr,
       txn_amount_inr / txn_count AS avg_txn_value_inr,
       txn_count / LAG(txn_count, 4) OVER (ORDER BY quarter_seq) - 1 AS txn_count_yoy,
       txn_amount_inr / LAG(txn_amount_inr, 4) OVER (ORDER BY quarter_seq) - 1 AS txn_amount_yoy
FROM q ORDER BY quarter_seq
