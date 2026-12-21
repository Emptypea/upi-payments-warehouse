-- Top 20 districts by transaction volume in the latest quarter.
SELECT * FROM (
  SELECT dd.district_display_name, dd.state_name,
         f.txn_count, f.txn_amount_inr, f.avg_txn_value_inr,
         f.txn_count / SUM(f.txn_count) OVER () AS share_of_national_volume,
         RANK() OVER (ORDER BY f.txn_count DESC) AS volume_rank
  FROM {gold}.fact_district_txn f
  JOIN {gold}.dim_district dd USING (district_key)
  JOIN {gold}.dim_date d USING (date_key)
  WHERE d.is_latest_quarter
)
WHERE volume_rank <= 20
ORDER BY volume_rank
