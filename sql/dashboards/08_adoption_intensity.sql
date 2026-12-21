-- Adoption intensity: quarterly transactions per registered user, by state and year (Q4 snapshot,
-- or the latest quarter for the current year).
WITH x AS (
  SELECT s.state_name, s.region, d.year, d.quarter,
         SUM(f.txn_count) AS txn_count
  FROM {gold}.fact_district_txn f JOIN {gold}.dim_date d USING (date_key) JOIN {gold}.dim_state s USING (state_key)
  GROUP BY 1, 2, 3, 4
), u AS (
  SELECT s.state_name, d.year, d.quarter, r.registered_users
  FROM {gold}.fact_state_registrations r JOIN {gold}.dim_date d USING (date_key) JOIN {gold}.dim_state s USING (state_key)
)
SELECT state_name, region, year, quarter, txns_per_registered_user FROM (
  SELECT x.state_name, x.region, x.year, x.quarter, x.txn_count / u.registered_users AS txns_per_registered_user,
         MAX(x.quarter) OVER (PARTITION BY x.state_name, x.year) AS last_q
  FROM x JOIN u USING (state_name, year, quarter)
)
WHERE quarter = last_q
ORDER BY state_name, year
