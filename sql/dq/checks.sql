-- Data quality checks. Each block returns the VIOLATING rows (0 rows = pass).
-- @severity error  -> pipeline fails;  warn -> recorded, pipeline continues.
-- Categories: completeness | uniqueness | referential_integrity | consistency | validity

-- ============================ COMPLETENESS ============================

-- @name: bronze_all_api_responses_successful
-- @category: completeness
-- @severity: error
-- @table: bronze.raw_pulse_files
-- @description: Every raw file is a successful API response
SELECT source_file, api_success, api_code
FROM {bronze}.raw_pulse_files
WHERE api_success IS NOT TRUE OR api_code <> 'SUCCESS';

-- @name: state_quarter_coverage_transactions
-- @category: completeness
-- @severity: error
-- @table: gold.fact_district_txn
-- @description: Every state has district transaction data for every quarter
SELECT s.state_name, d.quarter_label
FROM {gold}.dim_state s CROSS JOIN {gold}.dim_date d
LEFT ANTI JOIN (SELECT DISTINCT state_key, date_key FROM {gold}.fact_district_txn) f
  ON f.state_key = s.state_key AND f.date_key = d.date_key;

-- @name: state_quarter_category_coverage
-- @category: completeness
-- @severity: warn
-- @table: gold.fact_state_category_txn
-- @description: Every state x quarter x category combination is present
SELECT s.state_name, d.quarter_label, c.category_name
FROM {gold}.dim_state s CROSS JOIN {gold}.dim_date d CROSS JOIN {gold}.dim_transaction_category c
LEFT ANTI JOIN {gold}.fact_state_category_txn f
  ON f.state_key = s.state_key AND f.date_key = d.date_key AND f.category_key = c.category_key;

-- @name: state_quarter_merchant_registration_coverage
-- @category: completeness
-- @severity: warn
-- @table: gold.fact_state_registrations
-- @description: Registered-merchant counts exist for every state x quarter
SELECT s.state_name, d.quarter_label
FROM {gold}.dim_state s CROSS JOIN {gold}.dim_date d
LEFT JOIN {gold}.fact_state_registrations f ON f.state_key = s.state_key AND f.date_key = d.date_key
WHERE f.registered_merchants IS NULL;

-- @name: district_txn_measures_not_null
-- @category: completeness
-- @severity: error
-- @table: gold.fact_district_txn
-- @description: Transaction count and amount are populated
SELECT date_key, district_key FROM {gold}.fact_district_txn
WHERE txn_count IS NULL OR txn_amount_inr IS NULL;

-- ============================ UNIQUENESS ============================

-- @name: unique_grain_fact_state_category_txn
-- @category: uniqueness
-- @severity: error
-- @table: gold.fact_state_category_txn
-- @description: One row per state x quarter x category
SELECT state_key, date_key, category_key, COUNT(*) AS n
FROM {gold}.fact_state_category_txn GROUP BY 1, 2, 3 HAVING COUNT(*) > 1;

-- @name: unique_grain_fact_district_txn
-- @category: uniqueness
-- @severity: error
-- @table: gold.fact_district_txn
-- @description: One row per district x quarter
SELECT district_key, date_key, COUNT(*) AS n
FROM {gold}.fact_district_txn GROUP BY 1, 2 HAVING COUNT(*) > 1;

-- @name: unique_grain_fact_district_registrations
-- @category: uniqueness
-- @severity: error
-- @table: gold.fact_district_registrations
-- @description: One row per district x quarter
SELECT district_key, date_key, COUNT(*) AS n
FROM {gold}.fact_district_registrations GROUP BY 1, 2 HAVING COUNT(*) > 1;

-- @name: unique_grain_fact_state_registrations
-- @category: uniqueness
-- @severity: error
-- @table: gold.fact_state_registrations
-- @description: One row per state x quarter
SELECT state_key, date_key, COUNT(*) AS n
FROM {gold}.fact_state_registrations GROUP BY 1, 2 HAVING COUNT(*) > 1;

-- @name: unique_dim_district_key
-- @category: uniqueness
-- @severity: error
-- @table: gold.dim_district
-- @description: District surrogate key is unique (no hash collisions)
SELECT district_key, COUNT(*) AS n FROM {gold}.dim_district GROUP BY 1 HAVING COUNT(*) > 1;

-- @name: unique_dim_state_slug
-- @category: uniqueness
-- @severity: error
-- @table: gold.dim_state
-- @description: Natural key of dim_state is unique
SELECT state_slug, COUNT(*) AS n FROM {gold}.dim_state GROUP BY 1 HAVING COUNT(*) > 1;

-- ============================ REFERENTIAL INTEGRITY ============================

-- @name: ri_fact_state_category_txn
-- @category: referential_integrity
-- @severity: error
-- @table: gold.fact_state_category_txn
-- @description: Every fact row resolves to a state, date and category
SELECT f.* FROM {gold}.fact_state_category_txn f
LEFT JOIN {gold}.dim_state s ON s.state_key = f.state_key
LEFT JOIN {gold}.dim_date d ON d.date_key = f.date_key
LEFT JOIN {gold}.dim_transaction_category c ON c.category_key = f.category_key
WHERE s.state_key IS NULL OR d.date_key IS NULL OR c.category_key IS NULL;

-- @name: ri_fact_district_txn
-- @category: referential_integrity
-- @severity: error
-- @table: gold.fact_district_txn
-- @description: Every fact row resolves to a district, state and date
SELECT f.* FROM {gold}.fact_district_txn f
LEFT JOIN {gold}.dim_district dd ON dd.district_key = f.district_key
LEFT JOIN {gold}.dim_state s ON s.state_key = f.state_key
LEFT JOIN {gold}.dim_date d ON d.date_key = f.date_key
WHERE dd.district_key IS NULL OR s.state_key IS NULL OR d.date_key IS NULL;

-- @name: ri_fact_district_registrations
-- @category: referential_integrity
-- @severity: error
-- @table: gold.fact_district_registrations
-- @description: Every fact row resolves to a district, state and date
SELECT f.* FROM {gold}.fact_district_registrations f
LEFT JOIN {gold}.dim_district dd ON dd.district_key = f.district_key
LEFT JOIN {gold}.dim_state s ON s.state_key = f.state_key
LEFT JOIN {gold}.dim_date d ON d.date_key = f.date_key
WHERE dd.district_key IS NULL OR s.state_key IS NULL OR d.date_key IS NULL;

-- @name: ri_fact_state_registrations
-- @category: referential_integrity
-- @severity: error
-- @table: gold.fact_state_registrations
-- @description: Every fact row resolves to a state and date
SELECT f.* FROM {gold}.fact_state_registrations f
LEFT JOIN {gold}.dim_state s ON s.state_key = f.state_key
LEFT JOIN {gold}.dim_date d ON d.date_key = f.date_key
WHERE s.state_key IS NULL OR d.date_key IS NULL;

-- @name: ri_dim_district_state
-- @category: referential_integrity
-- @severity: error
-- @table: gold.dim_district
-- @description: Every district belongs to a known state
SELECT d.* FROM {gold}.dim_district d LEFT ANTI JOIN {gold}.dim_state s ON s.state_key = d.state_key;

-- @name: ri_silver_states_in_reference
-- @category: referential_integrity
-- @severity: error
-- @table: silver.txn_geo_quarterly
-- @description: Every state slug in the source data exists in the state reference seed
SELECT DISTINCT t.state_slug FROM {silver}.txn_geo_quarterly t
LEFT ANTI JOIN {silver}.ref_state r ON r.state_slug = t.state_slug;

-- ============================ CONSISTENCY ============================

-- @name: district_sum_matches_state_total
-- @category: consistency
-- @severity: error
-- @table: gold.fact_district_txn
-- @description: Sum of district transactions equals the state-level map total (within 0.5%)
WITH districts AS (
  SELECT state_slug, year, quarter, SUM(txn_count) AS cnt, SUM(txn_amount) AS amt
  FROM {silver}.txn_geo_quarterly WHERE geo_level = 'district' GROUP BY 1, 2, 3
), states AS (
  SELECT state_slug, year, quarter, txn_count AS cnt, txn_amount AS amt
  FROM {silver}.txn_geo_quarterly WHERE geo_level = 'state'
)
SELECT s.state_slug, s.year, s.quarter, s.cnt AS state_cnt, d.cnt AS district_cnt
FROM states s LEFT JOIN districts d USING (state_slug, year, quarter)
WHERE d.cnt IS NULL
   OR ABS(s.cnt - d.cnt) > 0.005 * s.cnt
   OR ABS(s.amt - d.amt) > 0.005 * s.amt;

-- @name: category_sum_matches_map_total
-- @category: consistency
-- @severity: warn
-- @table: gold.fact_state_category_txn
-- @description: Sum over categories (aggregated files) agrees with district totals (map files) within 1%
WITH cat AS (
  SELECT state_key, date_key, SUM(txn_count) AS cnt FROM {gold}.fact_state_category_txn GROUP BY 1, 2
), geo AS (
  SELECT state_key, date_key, SUM(txn_count) AS cnt FROM {gold}.fact_district_txn GROUP BY 1, 2
)
SELECT c.state_key, c.date_key, c.cnt AS category_cnt, g.cnt AS district_cnt
FROM cat c FULL OUTER JOIN geo g USING (state_key, date_key)
WHERE c.cnt IS NULL OR g.cnt IS NULL OR ABS(c.cnt - g.cnt) > 0.01 * GREATEST(c.cnt, g.cnt);

-- @name: country_total_matches_sum_of_states
-- @category: consistency
-- @severity: error
-- @table: silver.txn_category_quarterly
-- @description: India-level category totals equal the sum of state files (within 0.5%)
WITH st AS (
  SELECT year, quarter, category, SUM(txn_count) AS cnt
  FROM {silver}.txn_category_quarterly WHERE geo_level = 'state' GROUP BY 1, 2, 3
), ct AS (
  SELECT year, quarter, category, txn_count AS cnt
  FROM {silver}.txn_category_quarterly WHERE geo_level = 'country'
)
SELECT ct.*, st.cnt AS sum_of_states FROM ct LEFT JOIN st USING (year, quarter, category)
WHERE st.cnt IS NULL OR ABS(ct.cnt - st.cnt) > 0.005 * ct.cnt;

-- @name: top10_districts_match_map
-- @category: consistency
-- @severity: error
-- @table: silver.top_rankings
-- @description: Published top-10 district values match the district facts exactly
SELECT t.dataset, t.state_slug, t.district_name, t.year, t.quarter, t.metric_value, m.txn_count
FROM {silver}.top_rankings t
LEFT JOIN {silver}.txn_geo_quarterly m
  ON m.geo_level = 'district' AND m.state_slug = t.state_slug
 AND m.district_name = t.district_name AND m.year = t.year AND m.quarter = t.quarter
WHERE t.dataset = 'transaction' AND t.entity_level = 'district' AND t.scope_level = 'state'
  AND (m.txn_count IS NULL OR m.txn_count <> t.metric_value);

-- @name: state_registrations_match_district_sum
-- @category: consistency
-- @severity: warn
-- @table: gold.fact_state_registrations
-- @description: State registered users equal the sum over its districts (within 0.5%)
WITH d AS (
  SELECT state_key, date_key, SUM(registered_users) AS users
  FROM {gold}.fact_district_registrations GROUP BY 1, 2
)
SELECT s.state_key, s.date_key, s.registered_users, d.users AS district_sum
FROM {gold}.fact_state_registrations s LEFT JOIN d USING (state_key, date_key)
WHERE d.users IS NULL OR ABS(s.registered_users - d.users) > 0.005 * s.registered_users;

-- ============================ VALIDITY ============================

-- @name: non_negative_measures
-- @category: validity
-- @severity: error
-- @table: gold.fact_district_txn
-- @description: Counts and amounts are never negative
SELECT * FROM {gold}.fact_district_txn WHERE txn_count < 0 OR txn_amount_inr < 0;

-- @name: avg_txn_value_plausible
-- @category: validity
-- @severity: warn
-- @table: gold.fact_district_txn
-- @description: District average transaction value between Rs 50 and Rs 25,000 (where volume > 10k)
SELECT * FROM {gold}.fact_district_txn
WHERE txn_count > 10000 AND (avg_txn_value_inr < 50 OR avg_txn_value_inr > 25000);

-- @name: valid_quarter_and_year
-- @category: validity
-- @severity: error
-- @table: gold.dim_date
-- @description: Quarter is 1-4 and year is within the published range
SELECT * FROM {gold}.dim_date WHERE quarter NOT BETWEEN 1 AND 4 OR year < 2018 OR year > YEAR(current_date());

-- @name: no_quarter_gaps
-- @category: validity
-- @severity: error
-- @table: gold.dim_date
-- @description: Quarters form a continuous sequence with no gaps
SELECT * FROM (
  SELECT quarter_label, quarter_start_date,
         LAG(quarter_start_date) OVER (ORDER BY date_key) AS prev_start
  FROM {gold}.dim_date
) WHERE prev_start IS NOT NULL AND add_months(prev_start, 3) <> quarter_start_date;
