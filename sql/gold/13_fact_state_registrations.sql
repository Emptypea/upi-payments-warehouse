-- fact_state_registrations  | grain: state x quarter
-- Source: aggregated/user and aggregated/merchant state files.
WITH r AS (
  SELECT state_slug, year, quarter,
         MAX(CASE WHEN entity_type = 'user'     THEN registered_count END) AS registered_users,
         MAX(CASE WHEN entity_type = 'merchant' THEN registered_count END) AS registered_merchants
  FROM {silver}.registrations_quarterly
  WHERE geo_level = 'state'
  GROUP BY state_slug, year, quarter
)
SELECT d.date_key, s.state_key, r.registered_users, r.registered_merchants
FROM r
JOIN {gold}.dim_date d       ON d.year = r.year AND d.quarter = r.quarter
LEFT JOIN {gold}.dim_state s ON s.state_slug = r.state_slug
