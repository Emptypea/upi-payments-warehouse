-- fact_district_registrations  | grain: district x quarter
-- Registered PhonePe users and merchants (cumulative snapshot as published).
-- Merchant data starts later than user data, so registered_merchants can be NULL.
WITH r AS (
  SELECT state_slug, district_name, year, quarter,
         MAX(CASE WHEN entity_type = 'user'     THEN registered_count END) AS registered_users,
         MAX(CASE WHEN entity_type = 'merchant' THEN registered_count END) AS registered_merchants
  FROM {silver}.registrations_geo_quarterly
  WHERE geo_level = 'district'
  GROUP BY state_slug, district_name, year, quarter
)
SELECT
  d.date_key,
  xxhash64(r.state_slug, '|', r.district_name) AS district_key,
  s.state_key,
  r.registered_users,
  r.registered_merchants
FROM r
JOIN {gold}.dim_date d       ON d.year = r.year AND d.quarter = r.quarter
LEFT JOIN {gold}.dim_state s ON s.state_slug = r.state_slug
