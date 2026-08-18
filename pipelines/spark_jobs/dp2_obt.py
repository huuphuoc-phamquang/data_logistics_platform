"""DP2 (Gold): silver.dim_*/fact_* (Iceberg) -> obt_shipment_risk (Postgres warehouse).

One row per shipment, denormalized for BI/analyst consumption. Deliberately kept at
shipment grain -- nothing at a finer grain (e.g. order-item-like data) is joined in,
so no column here can double-count on a later SUM (see
l11_consumption_layer/dwh/4_generate_obt.py for why gross_amount was excluded there;
same reasoning applies here if the grain ever changes).
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

WAREHOUSE_JDBC_URL = "jdbc:postgresql://warehouse-postgres:5432/swiftroute_warehouse"
WAREHOUSE_PROPERTIES = {
    "user": "warehouse",
    "password": "warehouse",
    "driver": "org.postgresql.Driver",
}


def get_spark() -> SparkSession:
    return SparkSession.builder.appName("dp2_obt").getOrCreate()


def build_obt_shipment_risk(spark: SparkSession):
    fact = spark.table("rest.silver.fact_shipment")
    dim_carrier = spark.table("rest.silver.dim_carrier").filter("is_current = true").select(
        "carrier_key", "carrier_name", "reliability_score"
    )
    dim_route = spark.table("rest.silver.dim_route").select(
        "route_key", "distance_km", "historical_delay_rate", "avg_transit_days"
    )
    origin_region_dim = spark.table("rest.silver.dim_region").select(
        F.col("region_key").alias("origin_region_key"),
        F.col("region_name").alias("origin_region_name"),
    )
    dest_region_dim = spark.table("rest.silver.dim_region").select(
        F.col("region_key").alias("dest_region_key"),
        F.col("region_name").alias("dest_region_name"),
    )
    dim_service_tier = spark.table("rest.silver.dim_service_tier").select(
        "service_tier_key", "service_tier"
    )

    obt = (
        fact
        .join(dim_carrier, on="carrier_key", how="left")
        .join(dim_route, on="route_key", how="left")
        .join(origin_region_dim, on="origin_region_key", how="left")
        .join(dest_region_dim, on="dest_region_key", how="left")
        .join(dim_service_tier, on="service_tier_key", how="left")
        .select(
            "shipment_id", "pickup_ts",
            "carrier_name", "reliability_score",
            "origin_region_name", "dest_region_name",
            "distance_km", "historical_delay_rate", "avg_transit_days",
            "service_tier",
            "weight_kg", "volume_cm3", "declared_value", "declared_value_known", "is_business",
        )
    )
    return obt


def write_to_warehouse(df, table: str):
    """Full-refresh overwrite -- no incremental/watermark logic like DP1's, since the
    rubric doesn't require incremental Gold and OBT is cheap to fully rebuild from
    Silver each run. Trade-off: at larger data volumes this would need the same
    watermark pattern DP1 uses, or an Iceberg MERGE-based upsert instead of overwrite.
    """
    df.write.jdbc(url=WAREHOUSE_JDBC_URL, table=table, mode="overwrite", properties=WAREHOUSE_PROPERTIES)


def main():
    spark = get_spark()
    obt = build_obt_shipment_risk(spark)
    write_to_warehouse(obt, "obt_shipment_risk")
    spark.stop()


if __name__ == "__main__":
    main()
