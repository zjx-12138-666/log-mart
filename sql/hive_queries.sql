USE logmart;

-- Partition pruning: only one dt/hour directory is scanned.
SELECT article_id, COUNT(*) AS pv, ROUND(AVG(latency_ms), 2) AS avg_latency
FROM dwd_access_log_enriched
WHERE dt = '2026-12-22' AND hour = '20'
GROUP BY article_id
ORDER BY pv DESC
LIMIT 20;

-- Daily hotspot list from the ADS layer.
SELECT article_id, title, category, pv, uv, hot_score, rank
FROM ads_hot_article
WHERE dt = '2026-12-22'
ORDER BY rank
LIMIT 20;

-- Data quality audit: null keys and server errors.
SELECT
  COUNT(*) AS pv,
  SUM(CASE WHEN request_id IS NULL THEN 1 ELSE 0 END) AS null_request_ids,
  ROUND(100.0 * SUM(CASE WHEN status >= 500 THEN 1 ELSE 0 END) / COUNT(*), 4) AS error_rate
FROM dwd_access_log_enriched
WHERE dt = '2026-12-22';
