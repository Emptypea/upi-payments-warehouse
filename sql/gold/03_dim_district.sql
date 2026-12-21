-- dim_district: every (state, district) seen in any district-level source.
-- Surrogate key is a deterministic hash so it is stable across full refreshes.
-- State attributes are denormalised onto the district (star, not snowflake).
WITH d AS (
  SELECT state_slug, district_name, year * 10 + quarter AS dk
  FROM {silver}.txn_geo_quarterly WHERE geo_level = 'district'
  UNION ALL
  SELECT state_slug, district_name, year * 10 + quarter
  FROM {silver}.registrations_geo_quarterly WHERE geo_level = 'district'
),
agg AS (
  SELECT state_slug, district_name, MIN(dk) AS first_seen_date_key, MAX(dk) AS last_seen_date_key
  FROM d GROUP BY state_slug, district_name
)
SELECT
  xxhash64(a.state_slug, '|', a.district_name)            AS district_key,
  s.state_key,
  a.district_name,
  initcap(a.district_name)                                AS district_display_name,
  s.state_name,
  s.state_abbr,
  s.region,
  CAST(a.first_seen_date_key AS INT)                      AS first_seen_date_key,
  CAST(a.last_seen_date_key AS INT)                       AS last_seen_date_key,
  a.last_seen_date_key = (SELECT MAX(date_key) FROM {gold}.dim_date) AS is_active
FROM agg a
LEFT JOIN {gold}.dim_state s ON s.state_slug = a.state_slug
