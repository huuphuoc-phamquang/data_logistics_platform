# 04. Processing Jobs — Spark (rubric rows 15-20)

Three separate Spark jobs split this section, mirroring Flink's
baseline-vs-optimized split (see [`05_processing_jobs_flink.md`](05_processing_jobs_flink.md)):
`dp2_baseline.py` is a **fully self-contained, deliberately naive build**
(row 15) - it builds its own naive `silver_baseline.dim_*` (no SCD2) and
`silver_baseline.fact_shipment` (no dedup, no `declared_value_known`)
straight from Bronze, reading nothing from `silver.*`; `dp2_dim_fact.py`
(the DAG's `build_silver` task) is the **real, optimized build** - dedup,
SCD2, the `declared_value_known` flag (see
[`09_documentation_schema_design.md`](09_documentation_schema_design.md) §2-3
for the full dim/fact design). `dp2_optimizations.py` holds all five
Spark-UI-evidence demos (`demonstrate_skew`, `demonstrate_compaction`,
`demonstrate_high_cardinality`, `demonstrate_schema_evolution`,
`demonstrate_duplicates` - rows 16-19 plus the Lakehouse compaction demo,
which lives in [`06_data_storage.md`](06_data_storage.md)), reading both
`silver_baseline.*` and `silver.*`.

**Not Airflow tasks, by design**: unlike `build_silver`/`build_gold`,
`dp2_baseline.py` and `dp2_optimizations.py` are one-time evidence-capture
scripts, not production logic that needs to re-run on every DP2 execution -
same reasoning Flink's baseline/optimized jobs already follow (not Airflow
tasks either). Run them directly, in order, via `docker exec` into the same
`spark-master` container Airflow itself execs into (see
[`07_pipeline_orchestration.md`](07_pipeline_orchestration.md) for the DAG
that runs `build_silver`/`build_gold`):

```bash
# Baseline: bronze.raw_* -> silver_baseline.dim_*/fact_shipment
docker exec spark-master /opt/spark/bin/spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2,org.apache.iceberg:iceberg-aws-bundle:1.9.2 \
  --conf spark.sql.catalog.rest=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.rest.catalog-impl=org.apache.iceberg.rest.RESTCatalog \
  --conf spark.sql.catalog.rest.uri=http://iceberg-rest:8181 \
  --conf spark.sql.catalog.rest.warehouse=s3://warehouse/ \
  --conf spark.sql.catalog.rest.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.rest.client.region=us-east-1 \
  --conf spark.sql.catalog.rest.s3.endpoint=http://host.docker.internal:9000 \
  --conf spark.sql.catalog.rest.s3.path-style-access=true \
  --conf spark.sql.catalog.rest.s3.access-key-id=minioadmin \
  --conf spark.sql.catalog.rest.s3.secret-access-key=minioadmin \
  --conf spark.sql.defaultCatalog=rest \
  /opt/spark_jobs/dp2_baseline.py

# Demos: Spark UI evidence for rows 16-19 (skew, cardinality, schema evolution, duplicates)
# SPARK_DEMO_PAUSE_SECONDS pauses after each phase so there's time to screenshot
# the Spark UI (localhost:8083) before the app exits.
docker exec -e SPARK_DEMO_PAUSE_SECONDS=20 spark-master /opt/spark/bin/spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2,org.apache.iceberg:iceberg-aws-bundle:1.9.2 \
  --conf spark.sql.catalog.rest=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.rest.catalog-impl=org.apache.iceberg.rest.RESTCatalog \
  --conf spark.sql.catalog.rest.uri=http://iceberg-rest:8181 \
  --conf spark.sql.catalog.rest.warehouse=s3://warehouse/ \
  --conf spark.sql.catalog.rest.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.rest.client.region=us-east-1 \
  --conf spark.sql.catalog.rest.s3.endpoint=http://host.docker.internal:9000 \
  --conf spark.sql.catalog.rest.s3.path-style-access=true \
  --conf spark.sql.catalog.rest.s3.access-key-id=minioadmin \
  --conf spark.sql.catalog.rest.s3.secret-access-key=minioadmin \
  --conf spark.sql.defaultCatalog=rest \
  /opt/spark_jobs/dp2_optimizations.py
```

Must run `dp2_baseline.py` before `dp2_optimizations.py` (the demos read
`silver_baseline.*`), and both after `build_silver` has run at least once
(the baseline reuses `silver.dim_*`).

A separate git branch, `pre-optimization`, holds a hand-reverted snapshot of
DP2 from before any of this section's optimization work existed (dedup and
`declared_value_known` kept, since those are core Section 02/04 design, not
optimization work) - used to measure the whole Spark job's wall-clock time
before vs after, see §5 at the end of this document.

## 1. Skew (row 16, `demonstrate_skew`)

**Workload**: `fact_shipment` ⋈ `dim_route` groupBy `origin_region_key` - origin_region is 44.8% concentrated on the London/South_East hub corridor (a real skew from the generator's design).

**Optimization**: AQE's skew-join handling (`spark.sql.adaptive.skewJoin.enabled`) is ON by Spark's real default - never toggled here (an earlier draft of this demo disabled it to manufacture a "before" state, which wasn't honest: nobody actually turns off a default-on feature to get a baseline). The real reason nothing splits at this coursework's data scale (~280 KB total for `fact_shipment`) is the *threshold*: every partition sits well under AQE's default `skewedPartitionThresholdInBytes` (256 MB) - checked directly first, it never triggers regardless of on/off. To still demonstrate the *mechanism*, not just argue it exists, the threshold is temporarily lowered to 1 KB - small enough that the real 44.8%-concentrated partition crosses it - then restored, same honesty pattern as [`06_data_storage.md`](06_data_storage.md)'s manufactured fragmentation: at production volume the partition would cross the real 256 MB threshold on its own, no lowering needed.

![Stages tab, Spark's real default (AQE skew-join ON, 256 MB threshold, never crossed here) -- the groupBy stage runs as a single 1/1-task stage, one task carries the hub corridor's rows](img/skew-aqe-off.png)

![Stages tab, same AQE default, threshold lowered to 1 KB for demo scale -- the hub-corridor partition splits into multiple tasks](img/skew-aqe-on.png)

**Execution Result**: <!-- TODO(user): fill in after running demonstrate_skew and reading the Stages tab AND the printed `[skew] elapsed:` line - e.g. "N tasks before -> M tasks after, longest task Xs -> Ys; wall-clock A.AAAs -> B.BBBs". Note: at this data scale wall-clock is a secondary signal (dominated by fixed overhead) - task-count split from the Stages tab is the primary evidence, don't over-read the timing number if it's flat or noisy. -->

## 2. High cardinality (row 17, `demonstrate_high_cardinality`, `shipment_id`, ~12,000 distinct values, broadcast-join risk)

**Workload**: any join against `fact_shipment` (e.g. to `dim_carrier` for a
carrier-name lookup) - the real production risk of a high-cardinality table
isn't shuffle performance (Spark's default hash partitioning already handles
that fine, ~60 keys/partition at 200 shuffle partitions, no task overloaded)
- it's **join strategy**: a high-cardinality table must never be the
broadcast side of a join. An earlier draft of this demo instead contrasted
`spark.sql.shuffle.partitions=1` vs `200` - dropped because `=1` isn't
Spark's real default, just a manufactured strawman; this version demonstrates
a genuinely realistic misconfiguration instead.

**Optimization**: `fact_shipment.join(dim_carrier, "carrier_key")` run twice -
once with an explicit `.hint("broadcast")` forced onto `fact_shipment` (the
large, high-cardinality side - a real mistake: a human overriding Spark's
cost-based join-side decision), once with no hint (Spark's own optimizer
picks `dim_carrier`, the genuinely small side at 8 rows). Unlike the skew
demo above, no threshold needs lowering to reproduce this at coursework
scale: an explicit broadcast hint overrides Spark's size-based decision
unconditionally regardless of table size, so the dangerous plan shape shows
up here exactly as it would in production.

![Spark UI SQL tab, Physical Plan -- BroadcastExchange/BroadcastHashJoin forced onto fact_shipment via .hint("broadcast"), the high-cardinality side](img/cardinality-before.png)

![Spark UI SQL tab, Physical Plan -- no hint, Spark's cost-based optimizer broadcasts dim_carrier (8 rows) instead](img/cardinality-after.png)

**Execution Result**: <!-- TODO(user): fill in after running - e.g. "BEFORE plan: BroadcastHashJoin on fact_shipment, wall-clock A.AAAs; AFTER plan: BroadcastHashJoin on dim_carrier (or SortMergeJoin), wall-clock B.BBBs" (from the printed `[cardinality] elapsed:` line). At this data scale don't expect a dramatic timing gap - the plan shape (which side got broadcast) is the primary evidence; the risk the timing hints at only becomes an OOM at production scale. -->

**Why this needs no special handling beyond Spark's defaults, now shown rather than only argued**:
high cardinality is the *opposite* problem shape from skew (§1 above). Skew is
too few distinct key values, so a handful of partitions get disproportionate
data - that's what needed AQE's skew-join split. High cardinality is many
evenly-distributed distinct values (~12,000 shipment IDs, each with a
handful of rows at most), which is exactly the case Spark's default hash
partitioning is designed for. The one thing that *can* go wrong is a human
overriding the optimizer's join-strategy choice, demonstrated above - left
alone, Spark already gets it right.

The one real cost of high-cardinality identifiers is surrogate-key
generation, not join/shuffle performance: `monotonically_increasing_id()`
(used for `carrier_key`/`route_key`/etc.) does not guarantee stable values
across runs (known limitation, see
[`09_documentation_schema_design.md`](09_documentation_schema_design.md) §2).
`shipment_id` itself avoids this because `fact_shipment` keeps the natural
key directly rather than surrogate-keying it - deliberate, since it's the
grain of the table and the join target from Gold/Feature layers, not an
attribute needing a short numeric key.

## 3. Schema evolution (row 18, `demonstrate_schema_evolution`, `declared_value`/`is_business`)

**Workload**: `silver_baseline.fact_shipment` (`dp2_baseline.py` - the naive
counterpart, no `declared_value_known` flag) filtered on either side of the
2025-04-01 cutover after which `declared_value`/`is_business` started being
populated (structural absence, not a data-quality defect - the columns
didn't exist yet in the source system before that date).

**Optimization**: measures the null rate directly from Spark (SQL tab)
against `silver_baseline.fact_shipment` rather than only re-quoting
[`quality_report.md`](quality_report.md)'s number, split by the cutover
date, then checks the OPTIMIZED table's `declared_value_known` boolean
(`silver.fact_shipment`, added in `build_fact_shipment`, see
[`09_documentation_schema_design.md`](09_documentation_schema_design.md) §3)
makes the distinction explicit downstream instead of leaving "column didn't
exist yet" indistinguishable from "genuinely missing" - an apples-to-apples
Silver-vs-Silver before/after instead of comparing against raw Bronze.

![Spark UI SQL tab, silver_baseline.fact_shipment pickup_ts < 2025-04-01 query -- declared_value null rate, no flag to explain it](img/schema-evolution-before.png)

![Spark UI SQL tab, silver_baseline.fact_shipment pickup_ts >= 2025-04-01 query -- declared_value null rate](img/schema-evolution-after.png)

**Execution Result**: <!-- TODO(user): fill in after running - e.g. "baseline before: N/M null (X%), baseline after: N/M null (Y%), silver.fact_shipment.declared_value_known breakdown: ..." plus the printed `[schema-evolution] elapsed:` line - this demo is about null-rate correctness, not speed, so timing is a minor side note here, expected roughly flat since both queries scan the same table. -->

## 4. Duplicate handling (row 19, `demonstrate_duplicates`, re-ingested `shipment_id`)

**Workload**: `silver_baseline.fact_shipment` (no dedup) vs
`silver.fact_shipment` (deduped) - re-ingested shipments carry the same
`shipment_id` with a later `created_ts` (1.5% injected rate, see
[`02_data_generator_offline.md`](02_data_generator_offline.md) §2.3).

**Optimization**: `build_fact_shipment`'s
`Window.partitionBy("shipment_id").orderBy(created_ts.desc())` keeps only
the latest version per `shipment_id`; `dp2_baseline.py` deliberately omits
this step. Measured here as a real before/after row count straight from
Spark, comparing the two Silver-shaped tables directly (not the generator's
injected rate quoted a second time, and not a Bronze-vs-Silver comparison),
with a Stages-tab screenshot of the window-function shuffle stage that
performs the dedup.

![Stages tab, window-function shuffle deduping silver_baseline.fact_shipment by shipment_id](img/duplicates-before.png)

**Execution Result**: <!-- TODO(user): fill in after running - e.g. "silver_baseline: N rows, M distinct shipment_id (D duplicates, X%); silver.fact_shipment: M rows" plus the printed `[duplicates] elapsed:` line - this demo is about the duplicate row count, not speed, so timing is a minor side note (the deduped table is naturally smaller/no slower to scan). -->

## 5. Whole-job runtime: before vs after all optimizations (row 20 evidence)

The four demos above each isolate one problem in isolation. As a
higher-level check that the real Spark job (`build_silver`) is genuinely
**integrated into the pipeline** (row 20 - see
[`07_pipeline_orchestration.md`](07_pipeline_orchestration.md) for the DAG),
the `pre-optimization` git branch holds a hand-reverted snapshot of
`dp2_dim_fact.py`/`dp2_silver_gold.py` from before any of this section's
optimization work existed - no `demonstrate_*` functions, no
`dp2_baseline.py`/`dp2_optimizations.py`, no extra DAG tasks (`dedup` and
`declared_value_known` are kept, since those are core build logic from day
one, not optimization work - confirmed via `git log`, they predate every
commit in this repo's history).

Measured by running `build_silver` (`spark-submit dp2_dim_fact.py`) on each
branch against the same live stack and comparing wall-clock time:

| Branch | Tasks in `build_silver`'s Spark job | Wall-clock |
|---|---|---|
| `pre-optimization` | dims + fact build only | <!-- TODO(user): fill in --> |
| `coursework` (this branch) | dims + fact build only (demos moved to separate `dp2_baseline.py`/`dp2_optimizations.py` scripts, run manually, not part of `build_silver`) | <!-- TODO(user): fill in --> |

<!-- TODO(user): checkout pre-optimization, trigger build_silver, record
wall-clock (Spark UI or Airflow task duration); checkout coursework, trigger
build_silver again, record. Note: `build_silver` itself does the same dims+
fact work on both branches (dedup/SCD2/flag unchanged) - don't expect a large
gap here, since none of this section's optimizations live inside build_silver
itself in either branch. The real per-problem timing lives in §1-2's `_timed`
output (from running dp2_optimizations.py manually, coursework branch only,
no pre-optimization equivalent exists to compare against for those two). -->
