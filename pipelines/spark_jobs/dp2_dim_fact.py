"""DP2 (Silver): bronze.raw_* -> silver.dim_*/fact_* on the Iceberg REST catalog.

Catalog config comes from --conf (spark.sql.catalog.rest.*), passed in by
pipelines/dags/dp2_silver_gold.py, so tables here are read/written as `rest.bronze.raw_x`
/ `rest.silver.dim_x` / `rest.silver.fact_x`.

IMPORTANT asymmetry inherited from DP1: raw_carriers/raw_routes/raw_weather_events are
FULL-SNAPSHOT on every ingest_date partition (always read the latest partition only).
raw_shipments is INCREMENTAL (each partition holds only that run's new rows) -- reading
it means reading ALL partitions (the whole table), never filtering to "latest ingest_date".

This is the OPTIMIZED build only (mirrors pipelines/flink_jobs/traffic_window_agg.sql's
role) -- dedup, schema-evolution handling, and every other data-problem fix live here.
The deliberately naive counterpart is pipelines/spark_jobs/dp2_baseline.py (mirrors
kafka_to_iceberg.sql), and the Spark-UI-evidence demos comparing the two live in
pipelines/spark_jobs/dp2_optimizations.py -- kept out of this file so it stays exactly
"the real pipeline," nothing else.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def get_spark() -> SparkSession:
    return SparkSession.builder.appName("dp2_dim_fact").getOrCreate()


def load_bronze_latest_snapshot(spark: SparkSession, table: str):
    """For full-snapshot bronze tables (carriers/routes/weather_events): latest partition only."""
    df = spark.table(f"rest.bronze.raw_{table}")
    latest_ds = df.agg(F.max("ingest_date")).first()[0]
    return df.filter(F.col("ingest_date") == latest_ds).drop("ingest_date")


def load_bronze_incremental(spark: SparkSession, table: str):
    """For incremental bronze tables (shipments): every partition accumulated so far."""
    return spark.table(f"rest.bronze.raw_{table}").drop("ingest_date")


TRACKED_CARRIER_COLS = [
    "carrier_name", "reliability_score", "max_daily_capacity", "tier_coverage",
    "n_active_routes", "base_cost", "surcharge_rate", "payment_terms",
]


def build_dim_carrier_scd2(spark: SparkSession):
    """dim_carrier WITH SCD2 (valid_from_ts, valid_to_ts, is_current)."""
    src = load_bronze_latest_snapshot(spark, "carriers")
    now_ts = F.current_timestamp()

    if not spark.catalog.tableExists("rest.silver.dim_carrier"):
        dim = (
            src
            .withColumn("carrier_key", F.monotonically_increasing_id())
            .withColumn("valid_from_ts", now_ts)
            .withColumn("valid_to_ts", F.lit(None).cast("timestamp"))
            .withColumn("is_current", F.lit(True))
        )
        dim.writeTo("rest.silver.dim_carrier").createOrReplace()
        return

    current = spark.table("rest.silver.dim_carrier").filter("is_current = true")

    changed_cond = F.lit(False)
    joined = src.alias("s").join(current.alias("c"), on="carrier_id", how="left")
    for col in TRACKED_CARRIER_COLS:
        changed_cond = changed_cond | (F.col(f"s.{col}") != F.col(f"c.{col}")) | F.col(f"c.{col}").isNull()

    changed_or_new = joined.filter(changed_cond).select("s.*")
    if changed_or_new.limit(1).count() == 0:
        return  # nothing changed since last run -- leave dim_carrier untouched

    changed_ids = [r["carrier_id"] for r in changed_or_new.select("carrier_id").collect()]

    closed = (
        current.filter(F.col("carrier_id").isin(changed_ids))
        .withColumn("valid_to_ts", now_ts)
        .withColumn("is_current", F.lit(False))
    )
    unchanged = current.filter(~F.col("carrier_id").isin(changed_ids))
    max_key = current.agg(F.max("carrier_key")).first()[0] or 0
    new_versions = (
        changed_or_new
        .withColumn("carrier_key", F.monotonically_increasing_id() + max_key + 1)
        .withColumn("valid_from_ts", now_ts)
        .withColumn("valid_to_ts", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )
    closed.unionByName(unchanged).unionByName(new_versions).writeTo("rest.silver.dim_carrier").createOrReplace()


def build_dim_simple(spark: SparkSession, name: str):
    """dim_route / dim_region / dim_service_tier / dim_date -- no SCD2, full refresh."""
    if name == "route":
        dim = load_bronze_latest_snapshot(spark, "routes").withColumn(
            "route_key", F.monotonically_increasing_id()
        )

    elif name == "region":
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

    elif name == "service_tier":
        shipments = load_bronze_incremental(spark, "shipments")
        dim = shipments.select("service_tier").distinct().withColumn(
            "service_tier_key", F.monotonically_increasing_id()
        )

    elif name == "date":
        shipments = load_bronze_incremental(spark, "shipments")
        bounds = shipments.agg(
            F.min(F.to_date("pickup_ts")).alias("min_d"),
            F.max(F.to_date("pickup_ts")).alias("max_d"),
        ).first()
        dim = (
            spark.sql(
                f"SELECT explode(sequence(to_date('{bounds['min_d']}'), "
                f"to_date('{bounds['max_d']}'), interval 1 day)) as date_key"
            )
            .withColumn("year", F.year("date_key"))
            .withColumn("month", F.month("date_key"))
            .withColumn("day", F.dayofmonth("date_key"))
            .withColumn("day_of_week", F.dayofweek("date_key"))
            .withColumn("is_weekend", F.dayofweek("date_key").isin(1, 7))
        )

    else:
        raise ValueError(f"unknown simple dim: {name}")

    dim.writeTo(f"rest.silver.dim_{name}").createOrReplace()


def build_fact_shipment(spark: SparkSession):
    """fact_shipment: dedupe by shipment_id keep max created_ts, join in dim keys."""
    src = load_bronze_incremental(spark, "shipments")

    w = Window.partitionBy("shipment_id").orderBy(F.col("created_ts").desc())
    deduped = (
        src.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    dim_carrier = spark.table("rest.silver.dim_carrier").filter("is_current = true").select(
        "carrier_id", "carrier_key"
    )
    dim_route = spark.table("rest.silver.dim_route").select("route_id", "route_key")
    origin_region_dim = spark.table("rest.silver.dim_region").select(
        F.col("region_name").alias("origin_region"), F.col("region_key").alias("origin_region_key")
    )
    dest_region_dim = spark.table("rest.silver.dim_region").select(
        F.col("region_name").alias("dest_region"), F.col("region_key").alias("dest_region_key")
    )
    dim_service_tier = spark.table("rest.silver.dim_service_tier").select(
        "service_tier", "service_tier_key"
    )

    fact = (
        deduped
        .join(dim_carrier, on="carrier_id", how="left")
        .join(dim_route, on="route_id", how="left")
        .join(origin_region_dim, on="origin_region", how="left")
        .join(dest_region_dim, on="dest_region", how="left")
        .join(dim_service_tier, on="service_tier", how="left")
        .withColumn("declared_value_known", F.col("declared_value").isNotNull())
        .select(
            "shipment_id", "pickup_ts", "created_ts",
            "carrier_key", "route_key", "origin_region_key", "dest_region_key", "service_tier_key",
            "weight_kg", "volume_cm3", "declared_value", "is_business", "declared_value_known",
        )
    )
    fact.writeTo("rest.silver.fact_shipment").createOrReplace()


def build_fact_weather_episode(spark: SparkSession):
    src = load_bronze_latest_snapshot(spark, "weather_events")
    region_dim = spark.table("rest.silver.dim_region").select(
        F.col("region_name").alias("region"), "region_key"
    )
    fact = src.join(region_dim, on="region", how="left").select(
        "weather_event_id", "region_key", "event_type", "severity", "start_date", "end_date"
    )
    fact.writeTo("rest.silver.fact_weather_episode").createOrReplace()


def main():
    spark = get_spark()
    build_dim_carrier_scd2(spark)
    for name in ["route", "region", "service_tier", "date"]:
        build_dim_simple(spark, name)
    build_fact_shipment(spark)
    build_fact_weather_episode(spark)
    spark.stop()


if __name__ == "__main__":
    main()
