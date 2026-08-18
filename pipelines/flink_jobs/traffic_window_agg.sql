-- S4: windowed, deduplicated, watermark-bounded aggregation of the traffic
-- stream -- silver.fact_traffic_window. This is the "optimized" counterpart
-- to kafka_to_iceberg.sql's baseline pass-through: that job appends every
-- Kafka record to bronze.traffic_events untouched (verified 497,515 rows ==
-- 497,515 Kafka messages, i.e. 100% of duplicates/late/out-of-order events
-- pass straight through). This job instead:
--   1. dedups by event_id (provider retries, ~2% of events, see
--      generator_config.yaml duplicate_rate_stream)
--   2. bounds lateness with an event-time watermark, so window results are
--      emitted without waiting for the slowest possible straggler
--   3. aggregates into 15-min TUMBLE windows (matches
--      generator_config.yaml traffic_window_minutes) -- event_count per
--      window is where the ~10x incident burst becomes visible
--
-- Run via: docker exec flink-jobmanager /opt/flink/bin/sql-client.sh -f /opt/flink_jobs/traffic_window_agg.sql
-- Same jar/classpath setup as kafka_to_iceberg.sql (see infra/flink_jars/).

SET 'execution.checkpointing.interval' = '30s';
-- Default checkpoint storage is memory-backed and caps at 5 MB
-- (org.apache.flink.runtime.state.memory.MemCheckpointStreamFactory) -- the
-- dedup operator's ROW_NUMBER state (keyed by event_id, replaying the full
-- ~500K-event backlog from earliest-offset) blew past that in under a
-- minute and crash-looped the job with "Size of the state is larger than
-- the maximum permitted memory-backed state". Filesystem storage has no
-- such ceiling.
SET 'state.checkpoints.dir' = 'file:///tmp/flink-checkpoints';
-- Bound how long dedup/window state is kept per key. Without this, the
-- ROW_NUMBER state for every event_id ever seen accumulates forever. 30 min
-- covers the 20-min watermark bound above with headroom, so state is
-- cleared shortly after a key can no longer affect any open window.
SET 'table.exec.state.ttl' = '30 min';

CREATE TABLE kafka_traffic_events (
  event_id STRING,
  event_timestamp STRING,
  created_ts STRING,
  region STRING,
  congestion_level DOUBLE,
  incident_type STRING,
  incident_severity INT,
  event_time AS TO_TIMESTAMP(REPLACE(event_timestamp, 'T', ' ')),
  -- Bounded out-of-orderness. generator_config.yaml's
  -- late_delay_min_max_minutes is [5, 60] -- some events arrive up to 60 min
  -- after their event_timestamp. Waiting 60 min per window would make every
  -- window's output lag an hour behind, so we bound the watermark at 20 min
  -- instead and accept that stragglers past that bound are excluded from
  -- their window (Flink's default TVF window behavior -- no error, the row
  -- is just never counted). Measured drop rate from this tradeoff is in
  -- docs/05_processing_jobs_flink.md.
  WATERMARK FOR event_time AS event_time - INTERVAL '20' MINUTE
) WITH (
  'connector' = 'kafka',
  'topic' = 'traffic_events',
  'properties.bootstrap.servers' = 'kafka:19092',
  'properties.group.id' = 'flink-window-traffic',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'avro-confluent',
  'avro-confluent.url' = 'http://schema-registry:8081'
);

-- Dedup: keep the first-seen copy per event_id. ORDER BY proctime() (not
-- event_time) because the duplicate is a delivery-layer retry, not a
-- business-time concern -- whichever copy Flink sees first is as good as
-- any other, they're identical payloads.
CREATE VIEW deduped_events AS
SELECT event_id, event_time, region, congestion_level, incident_type
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proctime() ASC) AS rn
  FROM kafka_traffic_events
)
WHERE rn = 1;

CREATE CATALOG iceberg_catalog WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = 'http://iceberg-rest:8181',
  'warehouse' = 's3://warehouse/',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://host.docker.internal:9000',
  's3.path-style-access' = 'true',
  's3.access-key-id' = 'minioadmin',
  's3.secret-access-key' = 'minioadmin',
  'client.region' = 'us-east-1'
);

DROP TABLE IF EXISTS iceberg_catalog.silver.fact_traffic_window;

CREATE TABLE IF NOT EXISTS iceberg_catalog.silver.fact_traffic_window (
  region STRING,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  event_count BIGINT,
  avg_congestion DOUBLE,
  incident_event_count BIGINT,
  incident_share DOUBLE
);

INSERT INTO iceberg_catalog.silver.fact_traffic_window
SELECT
  region,
  window_start,
  window_end,
  COUNT(*) AS event_count,
  AVG(congestion_level) AS avg_congestion,
  SUM(CASE WHEN incident_type <> 'none' THEN 1 ELSE 0 END) AS incident_event_count,
  CAST(SUM(CASE WHEN incident_type <> 'none' THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(*) AS incident_share
FROM TABLE(
  TUMBLE(TABLE deduped_events, DESCRIPTOR(event_time), INTERVAL '15' MINUTES)
)
GROUP BY region, window_start, window_end;
