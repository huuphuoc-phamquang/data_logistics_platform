"""DP2 BASELINE: bronze.raw_* -> silver_baseline.dim_*/fact_shipment, the
deliberately naive/unoptimized counterpart to dp2_dim_fact.py -- mirrors the
role pipelines/flink_jobs/kafka_to_iceberg.sql plays for the streaming side
(a pure, unfixed pass-through), giving docs/04_processing_jobs_spark.md's
duplicate/schema-evolution write-ups one shared "before" reference, the same way Flink's write-ups are
all measured against ONE shared baseline (bronze.traffic_events).

Fully self-contained -- builds its OWN naive dims into the `silver_baseline`
namespace and does NOT read anything from `silver.*` or import anything from
dp2_dim_fact.py. This is what lets it run BEFORE the optimized build in
pipelines/dags/dp2_silver_gold.py, matching how a real DP2 would have looked
on its first pass, before SCD2/dedup/schema-evolution handling were added as
explicit optimizations -- not just a reverse-engineered "before" derived from
the optimized tables. The dim-building logic is intentionally duplicated from
dp2_dim_fact.py (not shared via import) for the same reason Flink's baseline
and optimized SQL files don't share code: each file needs to stand on its own
as "the naive version" / "the optimized version", not secretly depend on the
other.

What's naive here, vs dp2_dim_fact.py:
  - dim_carrier: plain full-refresh overwrite every run, no SCD2 (no
    valid_from_ts/valid_to_ts/is_current, no history tracking).
  - fact_shipment: no dedup (Window.partitionBy("shipment_id") step omitted)
    -- re-ingested duplicates pass straight through, same as Flink's baseline
    passing streaming duplicates straight into bronze.traffic_events.
  - fact_shipment: no `declared_value_known` flag -- nulls before/after the
    2025-04-01 schema cutover stay ambiguous ("column didn't exist yet" vs
    "genuinely missing" are indistinguishable).
  - dim_route/dim_region/dim_service_tier: same full-refresh logic as the
    optimized build (there's no "naive vs optimized" story for these -- they
    aren't part of the four demoed data problems), just written under
    `silver_baseline` instead of `silver` so this job never touches the real
    Silver tables.

Writes to a new `silver_baseline` namespace -- no explicit `ensure_namespace`
call needed; neither `silver` nor `feat` have one either (grepped the whole
repo), so the Iceberg REST catalog evidently auto-creates a namespace on the
first `writeTo(...).createOrReplace()` against it, same as those two already
rely on implicitly.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def get_spark() -> SparkSession:
    return SparkSession.builder.appName("dp2_baseline").getOrCreate()


def load_bronze_latest_snapshot(spark: SparkSession, table: str):
    """For full-snapshot bronze tables (carriers/routes/weather_events): latest partition only."""
    df = spark.table(f"rest.bronze.raw_{table}")
    latest_ds = df.agg(F.max("ingest_date")).first()[0]
    return df.filter(F.col("ingest_date") == latest_ds).drop("ingest_date")


def load_bronze_incremental(spark: SparkSession, table: str):
    """For incremental bronze tables (shipments): every partition accumulated so far."""
    return spark.table(f"rest.bronze.raw_{table}").drop("ingest_date")


def build_dim_carrier_naive(spark: SparkSession):
    """No SCD2 -- plain full-refresh overwrite, no history tracking at all."""
    src = load_bronze_latest_snapshot(spark, "carriers")
    dim = src.withColumn("carrier_key", F.monotonically_increasing_id())
    dim.writeTo("rest.silver_baseline.dim_carrier").createOrReplace()


def build_dim_route_naive(spark: SparkSession):
    dim = load_bronze_latest_snapshot(spark, "routes").withColumn(
        "route_key", F.monotonically_increasing_id()
    )
    dim.writeTo("rest.silver_baseline.dim_route").createOrReplace()


def build_dim_region_naive(spark: SparkSession):
    shipments = load_bronze_incremental(spark, "shipments")
    routes = load_bronze_latest_snapshot(spark, "routes")
    regions = (
        shipments.select(F.col("origin_region").alias("region_name"))
        .union(shipments.select(F.col("dest_region").alias("region_name")))
        .union(routes.select(F.col("origin_region").alias("region_name")))
        .union(routes.select(F.col("dest_region").alias("region_name")))
        .distinct()
    )
    dim = regions.withColumn("region_key", F.monotonically_increasing_id())
    dim.writeTo("rest.silver_baseline.dim_region").createOrReplace()


def build_dim_service_tier_naive(spark: SparkSession):
    shipments = load_bronze_incremental(spark, "shipments")
    dim = shipments.select("service_tier").distinct().withColumn(
        "service_tier_key", F.monotonically_increasing_id()
    )
    dim.writeTo("rest.silver_baseline.dim_service_tier").createOrReplace()


def build_fact_shipment_baseline(spark: SparkSession):
    """No dedup, no declared_value_known -- joined against this file's OWN
    naive silver_baseline.dim_* tables (never silver.dim_*)."""
    src = load_bronze_incremental(spark, "shipments")

    dim_carrier = spark.table("rest.silver_baseline.dim_carrier").select("carrier_id", "carrier_key")
    dim_route = spark.table("rest.silver_baseline.dim_route").select("route_id", "route_key")
    origin_region_dim = spark.table("rest.silver_baseline.dim_region").select(
        F.col("region_name").alias("origin_region"), F.col("region_key").alias("origin_region_key")
    )
    dest_region_dim = spark.table("rest.silver_baseline.dim_region").select(
        F.col("region_name").alias("dest_region"), F.col("region_key").alias("dest_region_key")
    )
    dim_service_tier = spark.table("rest.silver_baseline.dim_service_tier").select(
        "service_tier", "service_tier_key"
    )

    fact_baseline = (
        src  # NOT deduped -- re-ingested duplicates pass straight through
        .join(dim_carrier, on="carrier_id", how="left")
        .join(dim_route, on="route_id", how="left")
        .join(origin_region_dim, on="origin_region", how="left")
        .join(dest_region_dim, on="dest_region", how="left")
        .join(dim_service_tier, on="service_tier", how="left")
        # NOTE: no declared_value_known column -- schema-evolution nulls left ambiguous
        .select(
            "shipment_id", "pickup_ts", "created_ts",
            "carrier_key", "route_key", "origin_region_key", "dest_region_key", "service_tier_key",
            "weight_kg", "volume_cm3", "declared_value", "is_business",
        )
    )
    fact_baseline.writeTo("rest.silver_baseline.fact_shipment").createOrReplace()


def main():
    spark = get_spark()
    build_dim_carrier_naive(spark)
    build_dim_route_naive(spark)
    build_dim_region_naive(spark)
    build_dim_service_tier_naive(spark)
    build_fact_shipment_baseline(spark)
    spark.stop()


if __name__ == "__main__":
    main()
