"""DP3: bronze.traffic_events + silver.fact_shipment -> feat_shipment_traffic
(Iceberg, namespace `feat`).

Point-in-time correctness: for each shipment, join the MOST RECENT traffic
reading for its origin region at or before `pickup_ts` -- never a reading
from AFTER pickup, which would leak information a real-time system would not
have had yet at the moment of prediction. `event_timestamp`/`created_ts`
naming matches the feature-store convention (proposal + docs/09_documentation_schema_design.md §6).
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def get_spark() -> SparkSession:
    return SparkSession.builder.appName("dp3_features").getOrCreate()


def build_feat_shipment_traffic(spark: SparkSession):
    fact_shipment = spark.table("rest.silver.fact_shipment")
    dim_region = spark.table("rest.silver.dim_region")
    traffic = spark.table("rest.bronze.traffic_events")

    shipments = (
        fact_shipment.alias("f")
        .join(
            dim_region.select(F.col("region_key"), F.col("region_name")).alias("r"),
            F.col("f.origin_region_key") == F.col("r.region_key"),
            "left",
        )
        .select(
            F.col("f.shipment_id").alias("shipment_id"),
            F.col("f.pickup_ts").alias("pickup_ts"),
            F.col("r.region_name").alias("origin_region"),
        )
    )

    # Non-equi join (event_timestamp <= pickup_ts): fine at this data scale
    # (~500K traffic rows, ~12K shipments); would need bucketing/range-join
    # tuning before this data grows much larger.
    candidates = shipments.alias("s").join(
        traffic.alias("t"),
        (F.col("s.origin_region") == F.col("t.region"))
        & (F.col("t.event_timestamp") <= F.col("s.pickup_ts")),
        "left",
    )

    w = Window.partitionBy("s.shipment_id").orderBy(F.col("t.event_timestamp").desc())
    feat = (
        candidates
        .withColumn("rn", F.row_number().over(w))
        .filter((F.col("rn") == 1) | F.col("t.event_timestamp").isNull())
        .select(
            F.col("s.shipment_id").alias("shipment_id"),
            F.col("s.pickup_ts").alias("event_timestamp"),
            F.col("t.congestion_level").alias("traffic_congestion_level"),
            F.col("t.event_timestamp").alias("traffic_reading_ts"),
            F.col("t.incident_type").alias("traffic_incident_type"),
        )
        .withColumn("created_ts", F.current_timestamp())
    )
    return feat


def main():
    spark = get_spark()
    feat = build_feat_shipment_traffic(spark)
    feat.writeTo("rest.feat.feat_shipment_traffic").createOrReplace()
    spark.stop()


if __name__ == "__main__":
    main()
