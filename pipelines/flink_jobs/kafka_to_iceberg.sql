-- S2/S3: Flink reads Kafka topic `traffic_events` (Avro, Schema Registry) and
-- appends into bronze.traffic_events (Iceberg REST catalog) -- this REPLACES the
-- DP1b batch stand-in (pipelines/dags/dp1b_ingest_traffic_bronze.py) as the real
-- ingestion path for the streaming source. See that DAG's docstring for the
-- deprecation note.
--
-- Run via: docker exec flink-jobmanager /opt/flink/bin/sql-client.sh -f /opt/flink_jobs/kafka_to_iceberg.sql
-- Jars are NOT passed via `-j` (that flag doesn't reach the catalog factory's
-- classloader -- confirmed by experiment). The full transitive dependency
-- closure is instead bind-mounted at /opt/flink/lib/extra (see infra/flink_jars/
-- and docker-compose.kafka.yml). One jar in that closure, jline-3.9.0.jar,
-- shadowed Flink's own newer bundled jline and broke both the CREATE TABLE
-- itself (NoSuchMethodError on org.jline.utils.AttributedStyle.foreground) and
-- the SQL Client's error printer that was supposed to report it (both use
-- jline) -- that's what was masking the real error. Fix: delete that one jar
-- from infra/flink_jars/resolved/. Same shadowing pattern struck again
-- later with commons-math3-3.1.1.jar breaking the UI's Metrics/Checkpoints/
-- Watermarks tabs for traffic_window_agg.sql -- see docs/05_processing_jobs_flink.md S3.1.

-- Iceberg's Flink sink only commits data files to the table on checkpoint --
-- without this, rows are written but never become visible to readers.
SET 'execution.checkpointing.interval' = '30s';

CREATE TABLE kafka_traffic_events (
  event_id STRING,
  event_timestamp STRING,
  created_ts STRING,
  region STRING,
  congestion_level DOUBLE,
  incident_type STRING,
  incident_severity INT
) WITH (
  'connector' = 'kafka',
  'topic' = 'traffic_events',
  'properties.bootstrap.servers' = 'kafka:19092',
  'properties.group.id' = 'flink-bronze-traffic',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'avro-confluent',
  'avro-confluent.url' = 'http://schema-registry:8081'
);

-- Same 4 "dialects" S3 property lesson as pyiceberg/Spark/Trino -- this is Iceberg's
-- Flink catalog, its own property names again (mostly matching Spark's, since both
-- go through org.apache.iceberg.aws.s3.S3FileIO under the hood).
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

-- DP1b created bronze.traffic_events with an ingest_date partition meant for full-
-- table batch overwrite, which does not fit a continuous append stream (no
-- ingest_date column in this record). Since the streaming path REPLACES DP1b, drop
-- and let Iceberg recreate it unpartitioned, append-only -- matches the "bronze
-- stream is append-only, dedup happens at silver" design already written down in
-- docs/09_documentation_schema_design.md.
DROP TABLE IF EXISTS iceberg_catalog.bronze.traffic_events;

CREATE TABLE IF NOT EXISTS iceberg_catalog.bronze.traffic_events (
  event_id STRING,
  event_timestamp TIMESTAMP(6),
  created_ts TIMESTAMP(6),
  region STRING,
  congestion_level DOUBLE,
  incident_type STRING,
  incident_severity INT
);

INSERT INTO iceberg_catalog.bronze.traffic_events
SELECT
  event_id,
  TO_TIMESTAMP(REPLACE(event_timestamp, 'T', ' ')) AS event_timestamp,
  TO_TIMESTAMP(REPLACE(created_ts, 'T', ' ')) AS created_ts,
  region,
  congestion_level,
  incident_type,
  incident_severity
FROM default_catalog.default_database.kafka_traffic_events;
