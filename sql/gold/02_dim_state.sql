-- dim_state: 36 states / union territories, enriched from the reference seed.
SELECT
  CAST(ROW_NUMBER() OVER (ORDER BY r.state_slug) AS INT) AS state_key,
  r.state_slug,
  r.state_name,
  r.state_abbr,
  r.state_type,
  r.region
FROM {silver}.ref_state r
