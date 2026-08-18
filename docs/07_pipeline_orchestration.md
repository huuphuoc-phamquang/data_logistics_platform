# 07. Pipeline Orchestration — DP1 / DP2 / DP3 (rubric rows 28-33)

## 1. Refresh & Data Quality (as Airflow `validate_*`/`ingest_check` tasks)

Per-run gates, implemented as actual Airflow tasks (not just described)
across all 3 DAGs - see §2 below for the graph shape:

- **DP1** `validate_bronze`: row count > 0 and required columns present per
  Bronze table; measures (not gates on) dup-rate/missing-weight.
- **DP2** `ingest_check` (Bronze non-empty before Spark runs) +
  `validate_silver` (SCD2 uniqueness on `dim_carrier`, no `fact_shipment` row
  with a null dim key - a failed join) + `validate_gold` (Gold row count
  matches Silver) - split into two stage-appropriate gates so a broken Silver
  is caught before `build_gold` runs, and a broken Gold is caught before
  `optimize_gold_storage` indexes it.
- **DP3** `ingest_check` (both sources non-empty) +
  `validate_feat_shipment_traffic`: row count matches `fact_shipment`, and
  the point-in-time correctness invariant (`traffic_reading_ts <=
  event_timestamp`) actually gates the DAG.

**Not implemented**: volume anomaly vs a historical baseline (e.g. "today's
row count is N% below the trailing-7-day average") - current checks are
non-zero/referential/invariant gates, not statistical drift detection. Would
need a stored rolling baseline (Airflow Variable or a small metrics table)
to compare against; out of scope for this coursework's single-environment,
non-recurring-schedule setup.

## 2. Pipelines (rows 28-33)

Every DAG below follows the same shape the rubric asks for - a distinct
**Ingest** stage and a distinct **Validate** stage, not just a bare
transform - verified by triggering each DAG for real against the running
Airflow/Spark/Iceberg stack, not just by reading the code.

- **DP1** (`pipelines/dags/dp1_ingest_bronze.py`, rows 28-29): MinIO source buckets
  → Bronze on Iceberg (preflight → 4 parallel ingest tasks → validate →
  update watermark).

  ![DP1 Airflow graph: preflight_check fans out to 4 ingest tasks, joins into validate_bronze, then update_watermarks](img/dp1_ingest_bronze.png)

  `preflight_check` confirms source parquet exist and the Bronze namespace
  is ready; the 4 `ingest_*` tasks run in parallel (independent tables);
  `validate_bronze` gates `update_watermarks` - the watermark only advances
  if validation passed, so a bad ingest can't silently poison the next
  run's incremental filter.

- **DP2** (`pipelines/dags/dp2_silver_gold.py`, rows 30-31): Bronze → Silver
  (Iceberg, dedup/SCD2/skew handling, see
  [`09_documentation_schema_design.md`](09_documentation_schema_design.md))
  → Gold (`warehouse-postgres`, JDBC).
  `build_silver`/`build_gold` exec `spark-submit` inside the running
  `spark-master` container via the Docker SDK (over a mounted
  `docker.sock` - see §3 "Security basics" below). 7 tasks:
  `ingest_check → build_silver → validate_silver → build_gold →
  validate_gold → optimize_gold_storage → emit_lineage`.

  ![DP2 Airflow graph: ingest_check -> build_silver -> build_gold -> validate_silver_gold](img/dp2_silver_gold.png)

  *Stale: this screenshot predates the current 7-task shape (it shows an
  earlier 4-task version) - needs a recapture next time the DAG runs.*

  `ingest_check` fails fast if any `bronze.raw_*` table is empty, before
  Spark spends time on it. `validate_silver` checks the SCD2 invariant on
  `dim_carrier` (exactly one current row per `carrier_id`) and that no
  `fact_shipment` row has a null dimension key (unmatched join), right after
  `build_silver` - no point spending time on `build_gold` if Silver is
  broken. `validate_gold` then checks `obt_shipment_risk`'s row count
  matches `fact_shipment`'s, right after `build_gold` - verified run:
  12,000 / 12,000, no problems raised in either gate.

  `dp2_baseline.py` (naive baseline build) and `dp2_optimizations.py` (the
  rows 16-19 Spark-UI-evidence demos, see
  [`04_processing_jobs_spark.md`](04_processing_jobs_spark.md)) are
  deliberately **not** Airflow tasks - they're one-time evidence-capture
  scripts, not production logic that needs to re-run on every DP2
  execution. Same pattern as Flink below: run them directly via
  `docker exec`, see [`04_processing_jobs_spark.md`](04_processing_jobs_spark.md)
  for the exact commands.

- **Kafka + Flink** (`pipelines/streaming/produce_traffic_events.py`,
  `pipelines/flink_jobs/`): real streaming ingestion.
  `kafka_to_iceberg.sql` is the baseline pass-through into
  `bronze.traffic_events`; `traffic_window_agg.sql` is the dedup +
  watermark + windowed job that builds `silver.fact_traffic_window`
  directly from the stream. See
  [`05_processing_jobs_flink.md`](05_processing_jobs_flink.md). Neither
  Flink job is an Airflow task - both are long-running streaming jobs
  triggered directly via `docker exec` (see that document's §4
  "Verification").

- **DP3** (`pipelines/dags/dp3_features.py`, rows 32-33): builds
  `feat.feat_shipment_traffic` (see
  [`09_documentation_schema_design.md`](09_documentation_schema_design.md) §6).
  Not wired as an Airflow cross-DAG dependency on DP2/Kafka+Flink yet -
  trigger in order manually (DP1 + Kafka+Flink → DP2 → DP3) for a full
  rebuild.

  ![DP3 Airflow graph: ingest_check -> build_feat_shipment_traffic -> validate_feat_shipment_traffic](img/dp3_features.png)

  `ingest_check` confirms both upstream sources (`bronze.traffic_events`,
  `silver.fact_shipment`) are populated. `validate_feat_shipment_traffic`
  checks the row count matches `fact_shipment` (one feature row per
  shipment) and - the point this feature is actually designed around -
  that no row's `traffic_reading_ts` is after its `event_timestamp`
  (`pickup_ts`), i.e. no future information leak. Previously this
  invariant was only a docstring claim in the Spark job; it's now an
  Airflow task that fails the DAG if violated. Verified run: 12,000 rows,
  0 leaked rows, 0 missing traffic readings.

## 3. Security basics

(`coursework_proposal.md` core requirement): current posture is local-dev
only - default credentials everywhere (MinIO, both Postgres instances,
Trino), Trino `iceberg.security=ALLOW_ALL`, no RBAC. Airflow's scheduler
mounts the host's `docker.sock` to exec `spark-submit` inside `spark-master`,
which grants it root-equivalent access to the host Docker engine; acceptable
only for local coursework dev, a real deployment would use a proper
job-submission API (Livy, Spark Operator on k8s) instead. Data is synthetic
and contains no real PII, so no data-masking/access-control work was judged
necessary for this dataset specifically.
