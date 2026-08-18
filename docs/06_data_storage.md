# 06. Data Storage (rubric rows 26-27)

Both demos below run as part of DP2's Spark work - compaction inside the
`build_silver`/`dp2_optimizations.py` job (see
[`04_processing_jobs_spark.md`](04_processing_jobs_spark.md)), indexing as
its own Airflow task (see
[`07_pipeline_orchestration.md`](07_pipeline_orchestration.md)).

## 1. Lakehouse compaction (row 26, `demonstrate_compaction`)

**Workload**: `bronze.raw_carriers` is a full-snapshot table (see
`load_bronze_latest_snapshot`) - every DP1 run writes a brand new
`ingest_date` partition even though the 8 carriers rarely change.

**Bottleneck (at this coursework's data scale)**: checked directly first -
Spark's AQE already coalesces each write down to a single file per
partition (8 carriers is a few KB), so nothing fragments naturally here to
compact. At production data volumes (more carriers, more frequent writes)
this would fragment on its own; to still demonstrate the mechanism, the
latest partition is deliberately fragmented (`repartition(5)` before
write) before compacting it back down. Getting the fragmentation to
actually happen took defeating two things that were silently
re-coalescing it:
1. AQE's `coalescePartitions` (on by default) merges small post-shuffle
   partitions back down - switched off for this write.
2. Iceberg's own `write.distribution-mode` (default `hash` for a
   partitioned table) re-clusters rows by partition value before writing,
   overriding Spark's upstream partitioning regardless of AQE - set to
   `none` for this write so `repartition(5)` actually controls the file
   layout.

**Optimization** (`pipelines/spark_jobs/dp2_optimizations.py::demonstrate_compaction`):

```python
demo_ds = spark.sql("SELECT MAX(ingest_date) AS d FROM rest.bronze.raw_carriers").first()["d"]
spark.conf.set("spark.sql.adaptive.enabled", "false")
(
    spark.table("rest.bronze.raw_carriers")
    .filter(f"ingest_date = '{demo_ds}'")
    .repartition(5)
    .writeTo("rest.bronze.raw_carriers")
    .option("distribution-mode", "none")   # see the two gotchas above
    .overwritePartitions()
)
spark.conf.set("spark.sql.adaptive.enabled", "true")

# ... file_stats() BEFORE measured here ...

spark.sql("CALL rest.system.rewrite_data_files(table => 'bronze.raw_carriers')")

# ... file_stats() AFTER measured here ...
```

**Before/after** (verified run, 2026-07-22):

| | Files | Avg size | Total size |
|---|---|---|---|
| Before (1 partition deliberately fragmented into 5) | 8 | 3.6 KB | 29.1 KB |
| After (`rewrite_data_files`) | 4 | 4.1 KB | 16.4 KB |

The fragmented partition went from 5 files back to 1; the other 3
untouched partitions were unaffected (1 file each, as they already were).
Total size also drops (29.1 → 16.4 KB) because each small Parquet file
carries its own header/footer/schema overhead, eliminated when merged.

**Scan time before/after** (added after the run above - not yet re-measured):
<!-- TODO(user): fill in from the printed `[compaction scan] elapsed:` line -
e.g. "table scan A.AAAs (5 files) -> B.BBBs (1 file)". At single-digit file
counts the gap is expected to be small (dominated by fixed overhead, see
_timed's docstring in dp2_optimizations.py) - file count/size above is the
primary evidence, this is a secondary signal that matters more at production
file counts. -->

**Trade-off**: `rewrite_data_files` is a full rewrite of the affected data
- at real data volumes it's a scheduled maintenance job (e.g. weekly), not
something to run inline on every pipeline execution; it's only wired into
every `build_silver` run here because the dataset is small enough that the
cost is negligible and it doubles as a repeatable demo.

## 2. Datawarehouse indexing (row 27, `optimize_gold_storage`, `pipelines/dags/dp2_silver_gold.py`)

**Workload**: `obt_shipment_risk` (Gold, `warehouse-postgres`) filtered by
`pickup_ts` range - the realistic query shape for "this week's shipments".

**Bottleneck**: Spark's JDBC `mode=overwrite` (`dp2_obt.py::write_to_warehouse`)
drops and recreates the table every `build_gold` run, so any index has to
be (re)created after each write, not once - handled by
`CREATE INDEX IF NOT EXISTS idx_obt_shipment_risk_pickup_ts ON
obt_shipment_risk (pickup_ts)` running as its own DAG step after
`build_gold`.

**Optimization** (`pipelines/dags/dp2_silver_gold.py::optimize_gold_storage`,
its own Airflow task run via `EXPLAIN ANALYZE` before and after the index
exists, in the same task/transaction so it's a true within-run before/after,
not a stale comparison from a different day's data):

```python
probe_query = (
    "SELECT * FROM obt_shipment_risk "
    "WHERE pickup_ts >= '2025-01-01' AND pickup_ts < '2025-01-08'"
)
with psycopg2.connect(**WAREHOUSE_CONN) as conn, conn.cursor() as cur:
    cur.execute(f"EXPLAIN ANALYZE {probe_query}")
    before_plan = "\n".join(r[0] for r in cur.fetchall())   # Seq Scan

    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_obt_shipment_risk_pickup_ts "
        "ON obt_shipment_risk (pickup_ts)"
    )

    cur.execute(f"EXPLAIN ANALYZE {probe_query}")
    after_plan = "\n".join(r[0] for r in cur.fetchall())    # Bitmap Index Scan
```

**Before/after** (verified run, 2026-07-22, `WHERE pickup_ts >= '2025-01-01'
AND pickup_ts < '2025-01-08'`, 140 matching rows out of 12,000):

| | Plan | Execution time |
|---|---|---|
| Before | `Seq Scan on obt_shipment_risk` (scans all 12,000 rows, filters to 140) | 0.913 ms |
| After | `Bitmap Heap Scan` → `Bitmap Index Scan on idx_obt_shipment_risk_pickup_ts` | 0.118 ms |

~7.7x faster, and the plan itself changes shape (full scan → index scan),
not just a constant-factor speedup - at 12,000 rows the absolute
difference is small, but the plan change is what actually matters at
larger Gold table sizes where a sequential scan stops being cheap.
