"""DP3: build the offline feature table feat_shipment_traffic (Iceberg,
namespace `feat`) from bronze.traffic_events + silver.fact_shipment.

1. ingest_check                    # both source tables populated before Spark runs
2. build_feat_shipment_traffic     # the join itself (Spark)
3. validate_feat_shipment_traffic  # row count matches fact_shipment, and the
                                    # point-in-time invariant (no reading from
                                    # after pickup_ts) actually gates the DAG
                                    # instead of being an unchecked docstring claim

Depends on the Kafka+Flink streaming job (pipelines/flink_jobs/kafka_to_iceberg.sql,
traffic must be in Bronze) and dp2_silver_gold (fact_shipment/dim_region must
exist in Silver) having run at least once already -- not wired as an Airflow
cross-DAG dependency yet (trigger manually in the right order for now).
"""
import pendulum
from airflow.decorators import dag, task

from common.iceberg_utils import get_catalog
from common.spark_submit import ICEBERG_CONF, ICEBERG_PACKAGES, SPARK_SUBMIT_BASE, run_spark_submit


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 7, 1, tz="UTC"),
    catchup=False,
    tags=["dp3", "features"],
)
def dp3_features():
    @task
    def ingest_check():
        """Ingest stage: both upstream sources must be populated before the join
        below runs, or it would silently produce an empty/partial feature table."""
        catalog = get_catalog()
        problems = []
        traffic = catalog.load_table("bronze.traffic_events").scan().to_pandas()
        if len(traffic) == 0:
            problems.append("bronze.traffic_events: 0 rows")
        fact_shipment = catalog.load_table("silver.fact_shipment").scan().to_pandas()
        if len(fact_shipment) == 0:
            problems.append("silver.fact_shipment: 0 rows")
        if problems:
            raise ValueError(f"DP3 ingest check failed: {problems}")

    @task
    def build_feat_shipment_traffic():
        cmd = (
            SPARK_SUBMIT_BASE
            + ["--packages", ICEBERG_PACKAGES]
            + ICEBERG_CONF
            + ["/opt/spark_jobs/dp3_features.py"]
        )
        run_spark_submit(cmd)

    @task
    def validate_feat_shipment_traffic():
        """Validate stage: row count matches fact_shipment (one feature row per
        shipment), and no traffic reading leaks from after pickup_ts -- the
        point-in-time correctness the join is designed around, checked here
        rather than trusted from the join logic alone."""
        catalog = get_catalog()
        problems = []

        feat = catalog.load_table("feat.feat_shipment_traffic").scan().to_pandas()
        fact_shipment = catalog.load_table("silver.fact_shipment").scan().to_pandas()

        if len(feat) != len(fact_shipment):
            problems.append(
                f"feat_shipment_traffic: {len(feat)} rows, expected {len(fact_shipment)} "
                "(== fact_shipment, one feature row per shipment)"
            )

        has_reading = feat["traffic_reading_ts"].notna()
        leaked = has_reading & (feat["traffic_reading_ts"] > feat["event_timestamp"])
        if leaked.any():
            problems.append(
                f"{leaked.sum()} rows have traffic_reading_ts after event_timestamp "
                "(pickup_ts) -- future information leak"
            )

        if problems:
            raise ValueError(f"DP3 validate failed: {problems}")
        return {"rows": len(feat), "missing_traffic_reading": int((~has_reading).sum())}

    @task
    def emit_lineage():
        """Re-register lineage/schema/contract metadata in DataHub after every
        successful feature-table run -- see common/datahub_utils.py. DataHub is
        an optional/independent stack that often isn't up (e.g. after a Docker
        Desktop restart) -- warn instead of failing DP3, which already
        succeeded above this task."""
        from common.datahub_utils import run_emit_lineage
        try:
            run_emit_lineage()
        except Exception as e:
            print(f"[emit_lineage] WARNING: DataHub lineage refresh failed, "
                  f"DP3 output is unaffected: {e}")

    ingest_check() >> build_feat_shipment_traffic() >> validate_feat_shipment_traffic() >> emit_lineage()


dp3_features()
