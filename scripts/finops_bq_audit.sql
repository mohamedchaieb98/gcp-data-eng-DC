-- FinOps audit: Top 20 BigQuery jobs by bytes billed in the last 24 hours (EU region)
SELECT
  job_id,
  user_email,
  statement_type,
  total_bytes_billed / POW(1024, 4) AS tb_billed,
  ROUND((total_bytes_billed / POW(1024, 4)) * 6.0, 4) AS est_cost_eur,
  creation_time,
  TIMESTAMP_DIFF(end_time, start_time, SECOND) AS duration_sec
FROM `region-eu`.INFORMATION_SCHEMA.JOBS
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
  AND job_type = 'QUERY'
ORDER BY total_bytes_billed DESC
LIMIT 20;
