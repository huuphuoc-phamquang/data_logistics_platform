"""DP2: build Silver (dim/fact in Iceberg) and Gold (OBT in Postgres) from Bronze.

1. ingest_check          # bronze.raw_* tables have rows before Spark spends time on them
2. build_silver          # bronze.raw_* -> silver.dim_*/fact_* (Spark, dp2_dim_fact.py)
3. validate_silver       # SCD2 invariant, unmatched dim joins -- runs BEFORE build_gold
                          # so a broken Silver is caught before spending time on Gold
4. build_gold            # silver.dim_*/fact_* -> obt_shipment_risk (Spark)
5. validate_gold         # Gold row count vs Silver -- runs BEFORE the indexing
                          # optimization below, so a broken Gold is caught before
                          # spending time indexing it
6. optimize_gold         # Datawarehouse indexing on obt_shipment_risk -- Spark's JDBC
                          # overwrite drops/recreates the table every build_gold run, so
                          # the index is (re)created here, not once
7. emit_lineage          # re-register DataHub lineage/schema (non-fatal if DataHub is down)

`pipelines/spark_jobs/dp2_baseline.py` (naive baseline build) and
`pipelines/spark_jobs/dp2_optimizations.py` (the rows 16-19 Spark-UI-evidence
demos) are deliberately NOT Airflow tasks here -- they're one-time evidence-
capture scripts, not production pipeline logic that needs to re-run on every
DP2 execution. Same pattern this repo already uses for Flink: `kafka_to_
iceberg.sql`/`traffic_window_agg.sql` aren't Airflow tasks either, they're run
directly via `docker exec` (see `05_processing_jobs_flink.md` "Verification"). Run
them the same way -- see `docs/04_processing_jobs_spark.md` for the exact commands.

Both Spark stages run as `spark-submit` executed INSIDE the already-running `spark-master`
container (via the Docker SDK over the docker.sock mount), rather than via
SparkSubmitOperator/DockerOperator — this avoids needing a Spark client inside Airflow's
own image, and avoids the host-path bind-mount problem a freshly-created container would
have (spark-master already has ../pipelines/spark_jobs mounted at /opt/spark_jobs).
ingest_check/validate_silver/validate_gold instead query the Iceberg REST catalog directly
via pyiceberg (no Spark needed to just read row counts) plus a direct psycopg2 connection
for the Postgres-backed Gold table, since spark-submit is a subprocess with no return
channel back to Airflow.
"""
import pendulum
from airflow.decorators import dag, task

from common.iceberg_utils import get_catalog
from common.spark_submit import (
    ICEBERG_CONF,
    ICEBERG_PACKAGES,
    POSTGRES_PACKAGE,
    SPARK_SUBMIT_BASE,
    run_spark_submit,
)

BRONZE_TABLES = ["raw_shipments", "raw_carriers", "raw_routes", "raw_weather_events"]
WAREHOUSE_CONN = dict(host="warehouse-postgres", dbname="swiftroute_warehouse",
                       user="warehouse", password="warehouse")


@dag(
    schedule=None,  # triggered manually / after dp1 for now, no clock of its own yet
    start_date=pendulum.datetime(2026, 7, 1, tz="UTC"),
    catchup=False,
    tags=["dp2", "silver", "gold"],
)
def dp2_silver_gold():
    @task
    def ingest_check():
        """Ingest stage: Bronze source tables must exist and have rows before the
        Spark jobs below spend time reading them -- fail fast with a clear reason
        rather than have build_silver produce an empty/partial Silver."""
        catalog = get_catalog()
        problems = []
        for t in BRONZE_TABLES:
            df = catalog.load_table(f"bronze.{t}").scan().to_pandas()
            if len(df) == 0:
                problems.append(f"bronze.{t}: 0 rows")
        if problems:
            raise ValueError(f"DP2 ingest check failed: {problems}")

    @task
    def build_silver():
        """Spark job: bronze.raw_* -> silver.dim_*/fact_* (Iceberg)."""
        cmd = (
            SPARK_SUBMIT_BASE
            + ["--packages", ICEBERG_PACKAGES]
            + ICEBERG_CONF
            + ["/opt/spark_jobs/dp2_dim_fact.py"]
        )
        run_spark_submit(cmd)

    @task
    def validate_silver():
        """Validate stage (Silver): SCD2 invariant on dim_carrier (exactly one
        current row per carrier_id) and no fact_shipment row with a null dim key
        (unmatched join). Runs right after build_silver, before build_gold spends
        time on a possibly-broken Silver."""
        catalog = get_catalog()
        problems = []

        dim_carrier = catalog.load_table("silver.dim_carrier").scan().to_pandas()
        current_counts = dim_carrier[dim_carrier["is_current"]].groupby("carrier_id").size()
        if (current_counts != 1).any():
            bad = current_counts[current_counts != 1].index.tolist()
            problems.append(f"dim_carrier: carrier_id(s) without exactly 1 current row: {bad}")

        fact = catalog.load_table("silver.fact_shipment").scan().to_pandas()
        if len(fact) == 0:
            problems.append("fact_shipment: 0 rows")
        for key_col in ["carrier_key", "route_key", "origin_region_key", "dest_region_key", "service_tier_key"]:
            n_null = fact[key_col].isna().sum()
            if n_null:
                problems.append(f"fact_shipment: {n_null} rows with null {key_col} (unmatched dim join)")

        if problems:
            raise ValueError(f"DP2 validate_silver failed: {problems}")
        return {"fact_shipment_rows": len(fact)}

    @task
    def build_gold():
        """Spark job: silver.dim_*/fact_* -> obt_shipment_risk (Postgres warehouse)."""
        cmd = (
            SPARK_SUBMIT_BASE
            + ["--packages", f"{ICEBERG_PACKAGES},{POSTGRES_PACKAGE}"]
            + ICEBERG_CONF
            + ["/opt/spark_jobs/dp2_obt.py"]
        )
        run_spark_submit(cmd)

    @task
    def validate_gold(silver_metrics: dict):
        """Validate stage (Gold): obt_shipment_risk row count matches
        fact_shipment. Runs right after build_gold, before optimize_gold_storage
        spends time indexing a possibly-broken Gold table."""
        import psycopg2

        with psycopg2.connect(**WAREHOUSE_CONN) as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM obt_shipment_risk")
            gold_rows = cur.fetchone()[0]

        fact_rows = silver_metrics["fact_shipment_rows"]
        if gold_rows != fact_rows:
            raise ValueError(
                f"DP2 validate_gold failed: obt_shipment_risk {gold_rows} rows, "
                f"expected {fact_rows} (== fact_shipment)"
            )
        return {"obt_shipment_risk_rows": gold_rows}

    @task
    def optimize_gold_storage():
        """Datawarehouse optimization: obt_shipment_risk is a risk-scoring OBT that
        gets filtered by pickup_ts range in practice (e.g. "this week's shipments").
        Same query run twice via EXPLAIN ANALYZE, only difference is whether the
        index exists yet -- compare the plan (Seq Scan vs Index Scan) and actual
        runtime before/after (numbers written up in docs/06_data_storage.md).
        CREATE INDEX IF NOT EXISTS so re-running is a no-op once the
        index exists, but still runs every DAG run since build_gold's overwrite
        drops the table (and any index on it) each time."""
        import psycopg2

        probe_query = (
            "SELECT * FROM obt_shipment_risk "
            "WHERE pickup_ts >= '2025-01-01' AND pickup_ts < '2025-01-08'"
        )
        with psycopg2.connect(**WAREHOUSE_CONN) as conn, conn.cursor() as cur:
            cur.execute(f"EXPLAIN ANALYZE {probe_query}")
            before_plan = "\n".join(r[0] for r in cur.fetchall())
            print(f"[storage] BEFORE (no index):\n{before_plan}")

            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_obt_shipment_risk_pickup_ts "
                "ON obt_shipment_risk (pickup_ts)"
            )

            cur.execute(f"EXPLAIN ANALYZE {probe_query}")
            after_plan = "\n".join(r[0] for r in cur.fetchall())
            print(f"[storage] AFTER (with index):\n{after_plan}")

    @task
    def emit_lineage():
        """Re-register lineage/schema/contract metadata in DataHub after every
        successful Silver+Gold run -- see common/datahub_utils.py. DataHub is an
        optional/independent stack (README §7) that often isn't up (e.g. after a
        Docker Desktop restart) -- a governance refresh failing must not fail the
        DP2 pipeline that already succeeded above it, so this warns instead of
        raising."""
        from common.datahub_utils import run_emit_lineage
        try:
            run_emit_lineage()
        except Exception as e:
            print(f"[emit_lineage] WARNING: DataHub lineage refresh failed, "
                  f"DP2 output is unaffected: {e}")

    silver_metrics = validate_silver()

    (
        ingest_check()
        >> build_silver()
        >> silver_metrics
        >> build_gold()
        >> validate_gold(silver_metrics)
        >> optimize_gold_storage()
        >> emit_lineage()
    )


dp2_silver_gold()
