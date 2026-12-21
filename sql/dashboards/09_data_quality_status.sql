-- Latest data-quality run: one row per check.
SELECT category, check_name, severity, status, failed_rows, description, run_ts
FROM {gold}.dq_results
WHERE run_id = (SELECT MAX_BY(run_id, run_ts) FROM {gold}.dq_results)
ORDER BY CASE status WHEN 'FAIL' THEN 0 WHEN 'WARN' THEN 1 ELSE 2 END, category, check_name
