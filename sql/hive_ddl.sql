-- Run after uploading ./data to HDFS. Override base_path for your cluster.
SET hivevar:base_path=/user/logmart;
CREATE DATABASE IF NOT EXISTS logmart;
USE logmart;

CREATE EXTERNAL TABLE IF NOT EXISTS ods_access_log (
  raw_line STRING
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/ods/access_log';

CREATE EXTERNAL TABLE IF NOT EXISTS dwd_access_log_enriched (
  request_id STRING,
  ingest_ts TIMESTAMP,
  user_id STRING,
  session_id STRING,
  article_id STRING,
  action STRING,
  channel STRING,
  device STRING,
  province STRING,
  status INT,
  latency_ms BIGINT,
  bytes BIGINT,
  referrer STRING,
  user_agent STRING,
  event_ts TIMESTAMP,
  is_error INT,
  title STRING,
  category STRING,
  author_id STRING,
  publish_time STRING,
  content_length INT
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/dwd/access_log_enriched';

CREATE EXTERNAL TABLE IF NOT EXISTS dws_traffic_hourly (
  pv BIGINT, uv BIGINT, sessions BIGINT,
  avg_latency_ms DOUBLE, p95_latency_ms DOUBLE,
  error_rate DOUBLE, traffic_mb DOUBLE
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/dws/dws_traffic_hourly';

CREATE EXTERNAL TABLE IF NOT EXISTS dws_article_daily (
  article_id STRING, title STRING, category STRING,
  pv BIGINT, uv BIGINT, likes BIGINT, shares BIGINT,
  comments BIGINT, avg_latency_ms DOUBLE
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/dws/dws_article_daily';

CREATE EXTERNAL TABLE IF NOT EXISTS dws_channel_daily (
  channel STRING, pv BIGINT, uv BIGINT, sessions BIGINT,
  engagements BIGINT, engagement_rate DOUBLE
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/dws/dws_channel_daily';

CREATE EXTERNAL TABLE IF NOT EXISTS dws_province_daily (
  province STRING, pv BIGINT, uv BIGINT
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/dws/dws_province_daily';

CREATE EXTERNAL TABLE IF NOT EXISTS ads_hot_article (
  article_id STRING, title STRING, category STRING,
  pv BIGINT, uv BIGINT, likes BIGINT, shares BIGINT,
  comments BIGINT, avg_latency_ms DOUBLE,
  hot_score DOUBLE, rank INT
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/ads/ads_hot_article';

CREATE EXTERNAL TABLE IF NOT EXISTS ads_traffic_overview (
  pv BIGINT, uv BIGINT, sessions BIGINT,
  avg_latency_ms DOUBLE, p95_latency_ms DOUBLE,
  error_rate DOUBLE, peak_hour STRING
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/ads/ads_traffic_overview';

CREATE EXTERNAL TABLE IF NOT EXISTS ads_latency_alert (
  hour STRING, pv BIGINT, uv BIGINT, sessions BIGINT,
  avg_latency_ms DOUBLE, p95_latency_ms DOUBLE,
  error_rate DOUBLE, traffic_mb DOUBLE, alert_reason STRING
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/ads/ads_latency_alert';

MSCK REPAIR TABLE ods_access_log;
MSCK REPAIR TABLE dwd_access_log_enriched;
MSCK REPAIR TABLE dws_traffic_hourly;
MSCK REPAIR TABLE dws_article_daily;
MSCK REPAIR TABLE dws_channel_daily;
MSCK REPAIR TABLE dws_province_daily;
MSCK REPAIR TABLE ads_hot_article;
MSCK REPAIR TABLE ads_traffic_overview;
MSCK REPAIR TABLE ads_latency_alert;
