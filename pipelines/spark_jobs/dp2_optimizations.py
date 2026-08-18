"""DP2 Warehouse Optimization demos (rubric §8: skew, compaction, high
cardinality, schema evolution, duplicate handling) -- Spark-UI-evidence
write-ups comparing pipelines/spark_jobs/dp2_baseline.py's naive
silver_baseline.fact_shipment against dp2_dim_fact.py's real
silver.fact_shipment, plus two purely config-driven demos (skew, high
cardinality) that compare Spark settings on the real optimized table.

Requires both dp2_baseline.py and dp2_dim_fact.py to have already run --
wired after both in pipelines/dags/dp2_silver_gold.py.
"""
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Spark Standalone's Master UI (localhost:8083) only shows the detail/Stages
# tab for an app WHILE its driver is alive -- no history server is configured
# here, so a finished app's page goes blank. The demonstrate_* functions below
# normally run and finish in seconds, too fast to screenshot. Set this env var
# (seconds) to pause after each phase so there's time to open the UI and
# screenshot the Stages/SQL tab before the app exits. 0 (default) = no pause,
# for normal runs.
DEMO_PAUSE_SECONDS = int(os.environ.get("SPARK_DEMO_PAUSE_SECONDS", "0"))


def _pause_for_screenshot(label: str):
    if DEMO_PAUSE_SECONDS > 0:
        print(f"[demo] pausing {DEMO_PAUSE_SECONDS}s for screenshot -- {label} "
              f"-- open http://localhost:8083, click into this app, Stages/SQL tab")
        time.sleep(DEMO_PAUSE_SECONDS)


def _timed(action_fn):
    """Run action_fn() (a zero-arg callable that triggers a Spark action --
    .collect()/.count()/etc.) and return (result, elapsed_seconds).

    This is WALL-CLOCK time from the driver, not Spark's internal task
    duration -- it includes planning/py4j round-trip overhead on top of
    actual execution. At this coursework's data scale (fact_shipment ~280 KB),
    that fixed overhead can be as large as or larger than the difference the
    mechanism itself makes, so treat this as a secondary signal alongside the
    Spark UI screenshot (task count / physical plan), not a replacement for
    it -- same caveat this repo already applies to §8.1's skew demo.
    """
    start = time.perf_counter()
    result = action_fn()
    return result, time.perf_counter() - start


def _print_before_after(label: str, before_elapsed: float, after_elapsed: float):
    if before_elapsed > 0:
        ratio = before_elapsed / after_elapsed if after_elapsed > 0 else float("inf")
        direction = f"{ratio:.2f}x faster" if after_elapsed < before_elapsed else f"{1/ratio:.2f}x slower"
    else:
        direction = "n/a"
    print(f"[{label}] elapsed: BEFORE {before_elapsed:.3f}s -> AFTER {after_elapsed:.3f}s ({direction})")


def get_spark() -> SparkSession:
    return SparkSession.builder.appName("dp2_optimizations").getOrCreate()


def demonstrate_skew(spark: SparkSession):
    """rubric "Handle skew with explanation": join fact_shipment to dim_route on
    route_key, grouped by origin_region_key -- the 44.8% hub concentration on
    origin_region means one join/aggregation key gets far more rows than the rest.

    AQE's skew-join handling (spark.sql.adaptive.skewJoin.enabled) is ON by
    Spark's real default -- never toggled here, unlike an earlier draft of this
    demo that explicitly disabled it to manufacture a "before" state, which
    wasn't honest (you'd never actually turn off a default-on feature to get a
    baseline). The real reason nothing splits at this coursework's data scale
    (~280 KB total for fact_shipment) is AQE's *threshold*
    (skewedPartitionThresholdInBytes, default 256 MB) -- every partition here
    sits well under it, so AQE's skew detection stays idle regardless of
    on/off. To demonstrate the *mechanism* (not just argue it exists), the
    threshold is temporarily lowered to 1 KB -- small enough that the real
    44.8%-concentrated partition crosses it -- so AQE actually splits that
    partition into multiple tasks. Labelled explicitly as manufactured for the
    demo, same honesty pattern as demonstrate_compaction below: at production
    data volumes the partition would cross the real 256 MB threshold on its
    own, no lowering needed.
    """
    fact = spark.table("rest.silver.fact_shipment")
    dim_route = spark.table("rest.silver.dim_route")

    def run_query():
        return fact.join(dim_route, "route_key").groupBy("origin_region_key").count().collect()

    print("[skew] BEFORE (Spark's real default: AQE skew-join ON, threshold=256MB, "
          "never crossed at this data scale) -- check Spark UI Stages now")
    _, before_elapsed = _timed(run_query)
    _pause_for_screenshot("BEFORE -- single stage, no split, one task carries the hub corridor's rows")

    # Demo-only: lower the threshold so the manufactured-scale skew actually trips AQE.
    # AQE skew-join itself is never touched -- it was already on. Production would leave
    # this at the 256 MB default; the partition would cross it naturally at real volume.
    demo_threshold_bytes = 1024  # 1 KB -- well under any real partition here
    spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", str(demo_threshold_bytes))
    print(f"[skew] AFTER (same AQE default, threshold lowered to {demo_threshold_bytes}B "
          f"for demo scale) -- check Spark UI Stages again")
    _, after_elapsed = _timed(run_query)
    _pause_for_screenshot("AFTER -- the hub-corridor partition should now show as split into several tasks")

    # Restore the real default so nothing downstream inherits the demo-only threshold.
    spark.conf.unset("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes")
    _print_before_after("skew", before_elapsed, after_elapsed)


def demonstrate_compaction(spark: SparkSession):
    """rubric "How to optimize your data storage" -- Lakehouse: bronze.raw_carriers
    is a FULL-SNAPSHOT table -- every DP1 run writes a brand new ingest_date
    partition even though nothing about the 8 carriers actually changed. At THIS
    coursework's data scale (8 carriers, a few KB per partition), Spark's AQE
    already coalesces each write down to a single file, so nothing fragments on
    its own to compact -- checked directly (bronze.raw_carriers sat at 1 file
    per partition, 4 partitions, 4 files total, before this function ran). To
    still demonstrate the mechanism, the latest partition is deliberately
    fragmented here (repartition(5) forces 5 separate Spark write tasks -> 5
    small files in that one partition) before compacting it back down with
    Iceberg's rewrite_data_files. Labelled explicitly as manufactured for the
    demo, not a symptom this dataset produces naturally -- at production data
    volumes (more carriers, more frequent writes) this fragmentation would
    happen on its own without forcing it. Numbers written up in
    docs/06_data_storage.md.

    Two things had to be defeated to actually get 5 files, not 1, out of this
    write -- each was silently re-coalescing the data before it was worth
    writing 5 separate files:
    1. AQE's coalescePartitions (on by default) merges post-shuffle partitions
       back down when they're under the advisory size (default 64 MB), which a
       few KB of carrier data always is -- switched off for this write.
    2. Iceberg's own write.distribution-mode (default "hash" for a partitioned
       table) re-clusters rows by partition value before writing regardless of
       Spark's upstream partitioning -- overridden to "none" for this write so
       repartition(5) actually determines the file layout.
    """
    demo_ds = spark.sql("SELECT MAX(ingest_date) AS d FROM rest.bronze.raw_carriers").first()["d"]
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    (
        spark.table("rest.bronze.raw_carriers")
        .filter(f"ingest_date = '{demo_ds}'")
        .repartition(5)
        .writeTo("rest.bronze.raw_carriers")
        .option("distribution-mode", "none")
        .overwritePartitions()
    )
    spark.conf.set("spark.sql.adaptive.enabled", "true")

    def file_stats():
        row = spark.sql(
            "SELECT COUNT(*) AS n_files, SUM(file_size_in_bytes) AS total_bytes "
            "FROM rest.bronze.raw_carriers.files"
        ).first()
        n = row["n_files"] or 0
        total = row["total_bytes"] or 0
        return n, total

    n_before, bytes_before = file_stats()
    avg_before = bytes_before / n_before / 1024 if n_before else 0.0
    print(f"[compaction] BEFORE (partition ingest_date={demo_ds} deliberately "
          f"fragmented via repartition(5)): {n_before} data files, "
          f"avg {avg_before:.1f} KB/file, {bytes_before/1024:.1f} KB total")

    # Scan time before compaction -- more, smaller files means more file-open/footer-read
    # overhead per scan. At this coursework's file counts (single digits) the effect is
    # tiny compared to fixed driver overhead (see _timed's docstring); still measured for
    # completeness, same as the other demos.
    _, before_elapsed = _timed(lambda: spark.table("rest.bronze.raw_carriers").count())

    spark.sql("CALL rest.system.rewrite_data_files(table => 'bronze.raw_carriers')")

    n_after, bytes_after = file_stats()
    avg_after = bytes_after / n_after / 1024 if n_after else 0.0
    print(f"[compaction] AFTER: {n_after} data files, avg {avg_after:.1f} KB/file, "
          f"{bytes_after/1024:.1f} KB total")

    _, after_elapsed = _timed(lambda: spark.table("rest.bronze.raw_carriers").count())
    _print_before_after("compaction scan", before_elapsed, after_elapsed)


def demonstrate_high_cardinality(spark: SparkSession):
    """rubric "Handle high cardinality with explanation": shipment_id has ~12,000
    distinct values. The real production risk of a high-cardinality table isn't
    shuffle performance (Spark's default hash partitioning already handles that
    fine) -- it's JOIN STRATEGY: a high-cardinality table must never be the
    broadcast side of a join. Spark's cost-based optimizer already gets this
    right by default (dim_carrier, the genuinely small side at 8 rows, is what
    gets broadcast) -- the realistic failure mode is a human overriding that
    decision with an explicit broadcast hint on the wrong (large,
    high-cardinality) side.

    Unlike the skew demo, this needs no lowered threshold to reproduce at this
    data's small scale: an explicit .hint("broadcast") overrides Spark's
    size-based auto-decision unconditionally, regardless of data volume, so the
    dangerous plan shape shows up here exactly as it would in production. Uses
    dim_carrier rather than dim_route (the skew demo's join partner) so the two
    demos aren't reading the same query -- this one is about the join's
    Physical Plan (which side gets broadcast), not about task-level skew within
    a stage.
    """
    fact = spark.table("rest.silver.fact_shipment")
    dim_carrier = spark.table("rest.silver.dim_carrier").filter("is_current = true")

    print("[cardinality] BEFORE (misconfiguration: explicit broadcast hint forced onto "
          "fact_shipment, the HIGH-CARDINALITY side) -- check Spark UI SQL tab, Physical Plan")
    _, before_elapsed = _timed(
        lambda: fact.hint("broadcast").join(dim_carrier, "carrier_key")
        .select("shipment_id", "carrier_name").collect()
    )
    _pause_for_screenshot("BEFORE -- Physical Plan should show BroadcastExchange/BroadcastHashJoin "
                           "on fact_shipment -- dangerous at production scale (broadcast OOM risk)")

    print("[cardinality] AFTER (no hint -- Spark's own cost-based optimizer decides) -- "
          "check Spark UI SQL tab again")
    _, after_elapsed = _timed(
        lambda: fact.join(dim_carrier, "carrier_key")
        .select("shipment_id", "carrier_name").collect()
    )
    _pause_for_screenshot("AFTER -- Physical Plan should show the broadcast on dim_carrier "
                           "(the genuinely small side, 8 rows) instead -- Spark's real default behavior")

    # At this data scale (fact_shipment ~280 KB), broadcasting either side is cheap, so
    # don't expect a dramatic gap -- the plan shape (which side gets broadcast) is the
    # primary evidence here, not the timing. At production scale, forcing a broadcast on
    # the high-cardinality side is where this stops being "a bit slower" and becomes an
    # executor OOM risk instead.
    _print_before_after("cardinality broadcast", before_elapsed, after_elapsed)


def demonstrate_schema_evolution(spark: SparkSession):
    """rubric "Handle schema evolution with explanation": declared_value/is_business
    didn't exist as columns before 2025-04-01 (generator/design doc), so every row from
    that period has them as null -- structural, not a data-quality defect. Compares the
    naive baseline (silver_baseline.fact_shipment, no flag -- null rate measured
    directly, split by the 2025-04-01 cutover) against the optimized table's
    declared_value_known column (dp2_dim_fact.py::build_fact_shipment), which makes the
    distinction explicit for downstream consumers instead of leaving "column didn't
    exist yet" indistinguishable from "genuinely missing".
    """
    baseline = spark.table("rest.silver_baseline.fact_shipment")
    cutover = "2025-04-01"

    # Timing here is a side note, not the point -- this demo is about correctness
    # (null ambiguity), not query speed. Measured anyway for consistency with the
    # other demos; expect it to be roughly flat since both queries scan the same table.
    print("[schema-evolution] BEFORE cutover (silver_baseline.fact_shipment, no flag) -- "
          "check Spark UI SQL tab for this query")

    def before_query():
        before = baseline.filter(F.col("pickup_ts") < cutover)
        total = before.count()
        null = before.filter(F.col("declared_value").isNull()).count()
        return total, null

    (before_total, before_null), before_elapsed = _timed(before_query)
    before_rate = (before_null / before_total * 100) if before_total else 0.0
    print(f"[schema-evolution] pickup_ts < {cutover}: {before_null}/{before_total} "
          f"declared_value null ({before_rate:.1f}%)")
    _pause_for_screenshot("BEFORE cutover -- expect declared_value null rate near 100%")

    print("[schema-evolution] AFTER cutover (silver_baseline.fact_shipment, no flag) -- "
          "check Spark UI SQL tab again")

    def after_query():
        after = baseline.filter(F.col("pickup_ts") >= cutover)
        total = after.count()
        null = after.filter(F.col("declared_value").isNull()).count()
        return total, null

    (after_total, after_null), after_elapsed = _timed(after_query)
    after_rate = (after_null / after_total * 100) if after_total else 0.0
    print(f"[schema-evolution] pickup_ts >= {cutover}: {after_null}/{after_total} "
          f"declared_value null ({after_rate:.1f}%)")
    _pause_for_screenshot("AFTER cutover -- expect declared_value null rate near 0%")
    _print_before_after("schema-evolution query", before_elapsed, after_elapsed)

    fact_flagged = spark.table("rest.silver.fact_shipment").groupBy("declared_value_known").count()
    print("[schema-evolution] OPTIMIZED (silver.fact_shipment.declared_value_known) "
          "breakdown -- explicit flag instead of an ambiguous null:")
    for row in fact_flagged.collect():
        print(f"  declared_value_known={row['declared_value_known']}: {row['count']} rows")


def demonstrate_duplicates(spark: SparkSession):
    """rubric "Handle other offline data problem with explanation" (duplicates, the
    other explicitly-injected offline problem per docs/02_data_generator_offline.md §2.3):
    re-ingested shipments carry the same shipment_id with a later created_ts (1.5%
    injected rate). Compares the naive baseline (silver_baseline.fact_shipment, no
    dedup -- duplicates pass straight through) against the optimized table
    (silver.fact_shipment, deduped via Window.partitionBy("shipment_id").orderBy
    (created_ts.desc()) in dp2_dim_fact.py) -- an apples-to-apples Silver-shaped
    before/after instead of comparing against the raw Bronze source.
    """
    baseline = spark.table("rest.silver_baseline.fact_shipment")

    # Timing is a side note here too -- the point is the duplicate row count, not query
    # speed (the deduped table is smaller, so its scans are naturally not slower).
    print("[duplicates] BEFORE dedup (silver_baseline.fact_shipment) -- check Spark UI "
          "Stages now (window function shuffle)")
    n_baseline, before_elapsed = _timed(lambda: baseline.count())
    n_distinct = baseline.select("shipment_id").distinct().count()
    print(f"[duplicates] BEFORE: {n_baseline} rows, {n_distinct} distinct shipment_id "
          f"({n_baseline - n_distinct} duplicate rows, {(n_baseline - n_distinct) / n_baseline * 100:.1f}%)")
    _pause_for_screenshot("BEFORE -- silver_baseline.fact_shipment row count includes re-ingested duplicates")

    n_fact, after_elapsed = _timed(lambda: spark.table("rest.silver.fact_shipment").count())
    print(f"[duplicates] AFTER (silver.fact_shipment, deduped by shipment_id keeping max "
          f"created_ts): {n_fact} rows")
    _pause_for_screenshot("AFTER -- silver.fact_shipment row count matches distinct shipment_id count")
    _print_before_after("duplicates count", before_elapsed, after_elapsed)


def main():
    spark = get_spark()
    demonstrate_skew(spark)
    demonstrate_compaction(spark)
    demonstrate_high_cardinality(spark)
    demonstrate_schema_evolution(spark)
    demonstrate_duplicates(spark)
    spark.stop()


if __name__ == "__main__":
    main()
