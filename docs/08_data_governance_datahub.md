# 08. Data Governance — DataHub (rubric rows 34-39)

Stood up DataHub's official quickstart stack (`infra/datahub/docker-compose.quickstart.yml`,
pinned to `v1.5.0.6` matching the CLI's own default version mapping -
downloaded directly from the DataHub repo rather than hand-authored, given
how many interdependent services it wires together: Kafka, MySQL, OpenSearch,
GMS, frontend). Runs on its own `datahub_network`/project (`name: datahub` in
the compose file), separate from `infra_default`. Frontend UI:
`localhost:9002` (login `datahub`/`datahub`); GMS API: `localhost:8080`
(this is why Spark's master UI moved to `8083`, see
[`04_processing_jobs_spark.md`](04_processing_jobs_spark.md)).

`pipelines/datahub/emit_lineage.py` registers all 14 real tables (Bronze
through Feature/Gold) plus 9 lineage edges, column-level schema
(name/type/description per field, transcribed from the actual table
definitions), and a minimal "data contract" per dataset (description, SLA
target - see
[`09_documentation_schema_design.md`](09_documentation_schema_design.md) §1.3,
technical owner) via
`SchemaMetadataClass`/`DatasetPropertiesClass`/`OwnershipClass`. It's a
**full idempotent re-emit, not a diff** against a live schema (the field
lists are transcribed by hand, not introspected) - re-running it after any
schema/pipeline change is what keeps DataHub in sync, not a one-time setup
step.

**Now triggered automatically**: each of DP1/DP2/DP3's Airflow DAGs runs
`emit_lineage.py` as its final task
(`pipelines/dags/common/datahub_utils.py::run_emit_lineage`), exec'd inside
the long-lived `datahub-emitter` sidecar container
(`infra/docker-compose.datahub-emitter.yml` - same "exec into an
already-running container" pattern as `spark-master`, chosen for the same
reason: no per-run `pip install` or host-path bind-mount guessing). There is
still no OpenLineage/native Airflow-DataHub plugin - this is Airflow calling
the same hand-written script a human previously ran by hand, just wired as
a DAG task instead of a manual `docker run --rm`. DataHub is still an
optional/independent stack (often down after a Docker Desktop restart) - the
`emit_lineage` task catches failures and prints a warning rather than
failing DP1/DP2/DP3, so a governance-layer outage never blocks the actual
data pipelines (see
[`07_pipeline_orchestration.md`](07_pipeline_orchestration.md) for the DAGs).

**Evidence** (verified run, 2026-07-22 manual run; automatic Airflow-triggered
re-emit added 2026-07-27) - lineage, schema documentation, and column
metadata registered across DP1, DP2, and DP3 datasets:

## 1. DP1 - `bronze.raw_carriers` (row 34-35)

![DataHub Lineage tab: bronze.raw_carriers -> silver.dim_carrier](img/datahub-lineage-bronze-carriers.png)

![DataHub Documentation tab: bronze.raw_carriers description](img/datahub-documentation-bronze-carriers.png)

![DataHub Columns tab: bronze.raw_carriers schema, 10 fields with types and descriptions](img/datahub-columns-bronze-carriers.png)

## 2. DP2 - `silver.fact_shipment` (row 36-37)

![DataHub Lineage tab: dim_carrier/dim_region/dim_route/dim_service_tier/bronze.raw_shipments -> silver.fact_shipment -> feat.feat_shipment_traffic/obt_shipment_risk](img/datahub-lineage-silver-fact-shipment.png)

![DataHub Documentation tab: silver.fact_shipment description](img/datahub-documentation-silver-fact-shipment.png)

![DataHub Columns tab: silver.fact_shipment schema, 13 fields incl. FK descriptions](img/datahub-columns-silver-fact-shipment.png)

## 3. DP3 - `feat.feat_shipment_traffic` (row 38-39)

![DataHub Lineage tab: bronze.traffic_events/silver.dim_region/silver.fact_shipment -> feat.feat_shipment_traffic](img/datahub-lineage-feat-shipment-traffic.png)

![DataHub Documentation tab: feat.feat_shipment_traffic description](img/datahub-documentation-feat-shipment-traffic.png)

![DataHub Columns tab: feat.feat_shipment_traffic schema, 6 fields incl. point-in-time correctness note](img/datahub-columns-feat-shipment-traffic.png)
