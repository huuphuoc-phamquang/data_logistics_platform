"""Shared spark-submit config/helper for any DAG that runs a Spark job against
the Iceberg REST catalog (DP2, DP3...). Kept in `common/` (not duplicated per
DAG) because catalog config drifting between DAGs would be a silent, hard-to-
debug correctness bug, not just style.
"""

SPARK_MASTER_CONTAINER = "spark-master"
SPARK_SUBMIT_BASE = ["/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077"]

# iceberg-aws-bundle (not hadoop-aws) -- S3FileIO uses AWS SDK v2 (software.amazon.awssdk.*);
# hadoop-aws bundles SDK v1 (com.amazonaws.*), causing a NoClassDefFoundError mismatch.
ICEBERG_PACKAGES = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2,org.apache.iceberg:iceberg-aws-bundle:1.9.2"
POSTGRES_PACKAGE = "org.postgresql:postgresql:42.7.3"

# Same s3.* "dialect" as common/iceberg_utils.py, scoped under spark.sql.catalog.rest.*
# (Spark's convention for per-catalog config) instead of pyiceberg's flat kwargs.
ICEBERG_CONF = [
    # exec'd via Docker SDK -> HOME resolves to "/nonexistent" for the container's
    # default user, which Ivy (used to resolve --packages) can't write its cache to.
    # Redirect it to /tmp, which is always writable.
    "--conf", "spark.jars.ivy=/tmp/.ivy2",
    # Without this, Spark's SQL parser doesn't recognize Iceberg's `CALL
    # catalog.system.<procedure>(...)` syntax at all -- fails as a plain
    # ParseException ("Syntax error at or near 'CALL'"), not a missing-procedure
    # error, so it's easy to misdiagnose as the procedure itself being wrong.
    "--conf", "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "--conf", "spark.sql.catalog.rest=org.apache.iceberg.spark.SparkCatalog",
    "--conf", "spark.sql.catalog.rest.catalog-impl=org.apache.iceberg.rest.RESTCatalog",
    "--conf", "spark.sql.catalog.rest.uri=http://iceberg-rest:8181",
    "--conf", "spark.sql.catalog.rest.warehouse=s3://warehouse/",
    "--conf", "spark.sql.catalog.rest.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
    # AWS SDK v2 (used by S3FileIO) needs a region even for a non-AWS endpoint like
    # MinIO -- same "no region in provider chain" error we already hit fixing Trino.
    "--conf", "spark.sql.catalog.rest.client.region=us-east-1",
    "--conf", "spark.sql.catalog.rest.s3.endpoint=http://host.docker.internal:9000",
    "--conf", "spark.sql.catalog.rest.s3.path-style-access=true",
    "--conf", "spark.sql.catalog.rest.s3.access-key-id=minioadmin",
    "--conf", "spark.sql.catalog.rest.s3.secret-access-key=minioadmin",
    "--conf", "spark.sql.defaultCatalog=rest",
]


def run_spark_submit(cmd: list[str]) -> None:
    """Exec `cmd` inside the running spark-master container via the Docker SDK."""
    import docker

    client = docker.from_env()
    container = client.containers.get(SPARK_MASTER_CONTAINER)
    exit_code, output = container.exec_run(cmd, workdir="/opt/spark_jobs")
    print(output.decode(errors="replace"))
    if exit_code != 0:
        raise RuntimeError(f"spark-submit failed (exit {exit_code}): {' '.join(cmd)}")
