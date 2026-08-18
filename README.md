# SwiftRoute Data Platform

An end-to-end Data + AI platform for **SwiftRoute Logistics**, a simulated UK parcel delivery network. This README summarizes the platform architecture; detailed design and evidence live in [`docs/`](docs/).

## Table of Contents

1. [Business Domain](#1-business-domain)
2. [System Deployment Diagram](#2-system-deployment-diagram)
3. [Repo Structure](#3-repo-structure)
4. [Getting Started](#4-getting-started)
5. [Data Pipelines](#5-data-pipelines)
6. [Data Governance](#6-data-governance)
7. [System Status & Scope](#7-system-status--scope)
8. [Documentation Index](#8-documentation-index)

---

## 1. Business Domain

**SwiftRoute Logistics**: 8 regions, 8 carriers, 40 routes, ~12,000 shipments
simulated over 540 days. The business problem the downstream AI track targets:
predict **delivery delay risk at pickup time**, so Operations can intervene
(reroute, switch carrier, warn the customer) on the **top-15% riskiest
shipments** - their fixed intervention capacity.

The platform ingests two kinds of upstream data (simulated as if owned by
another department, pulled across a storage boundary, never read locally):

- **Offline / batch**: shipments, carriers, routes, weather events (Parquet).
- **Streaming**: regional traffic conditions, one event per region per
  15-minute window, with realistic problems (late arrivals, bursts,
  duplicates, sensor gaps).

Labels (`is_delayed`) are generated from a calibrated log-odds model over
carrier reliability, weather, live traffic, distance, service tier, and
seasonality, so the planted signal is recoverable downstream (Logistic
Regression val AUC ≈ 0.84 against a Bayes ceiling of 0.852). Full rationale:
[`docs/02_data_generator_offline.md`](docs/02_data_generator_offline.md).

Bronze → Silver → Gold → Feature-store layering follows a lakehouse pattern:
Iceberg (via a REST catalog) over MinIO for Bronze/Silver/Feature zones, a
dedicated PostgreSQL warehouse for the Gold OBT. Full rationale:
[`docs/09_documentation_schema_design.md`](docs/09_documentation_schema_design.md).

## 2. System Deployment Diagram

Every box is an independently deployable unit (its own container / Docker
Compose service). Arrows follow the direction of data flow, numbered and
color-coded per flow (legend below the diagram).

![SwiftRoute system deployment diagram](docs/img/architecture.png)

Legend: **B#** batch/offline pipelines &nbsp;&nbsp;**S#** streaming ingestion
&nbsp;&nbsp;**C#** developer query/consume &nbsp;&nbsp;**G#** governance
&nbsp;&nbsp;thin gray = internal infra link (not a primary user flow).
`IC` = call to the Iceberg REST catalog API; `S3` (in an edge label) = read/write
of actual data files in MinIO's `warehouse` bucket; `meta` = the catalog's own
metadata-file read/write inside that same bucket - these travel together for
any client touching an Iceberg table.

Notes:

- **B1** is the only place the generator container touches MinIO;
  everything downstream pulls from MinIO, never from the generator's local
  volume (source-system boundary, see [`docs/02_data_generator_offline.md`](docs/02_data_generator_offline.md)).
- Streaming path (orange, **S1–S3**): the generator's hourly traffic files
  are replayed onto Kafka, validated against Schema Registry, and Flink
  appends the result straight into `bronze.traffic_events` - this is a real
  streaming ingestion path in addition to the batch pipelines, not a
  requirement substitute.
- Batch path (blue, **B1–B11**): DP1 (Airflow) writes `bronze.raw_*`, Spark
  (DP2/DP3, invoked via `exec spark-submit` - a control call, no data, **B6**)
  builds `silver.dim_*/fact_*`/`feat_*` and the Gold OBT in
  `warehouse-postgres`.
- Governance (gray, **G1–G2**): `emit_lineage.py` runs as the final task of
  each DP1/DP2/DP3 Airflow DAG, exec'd inside the long-lived
  `datahub-emitter` sidecar (`infra/docker-compose.datahub-emitter.yml`) -
  same "exec into an already-running container" pattern as Spark's **B6**.
  Still no OpenLineage/native Airflow-DataHub plugin - Airflow is calling the
  same hand-written re-emit script a human used to run manually, now wired as
  a DAG task so DataHub stays in sync automatically after every run instead
  of needing a manual re-run. Non-fatal by design: DataHub is still an
  optional/independent stack (§7), so a missing/down `datahub-emitter` just
  logs a warning rather than failing DP1/DP2/DP3.
- Developer consume (green, **C1–C4**): DBeaver reaches Silver through Trino
  and Gold directly.
- Editable source: [`docs/architecture.drawio`](docs/architecture.drawio).
  Full port map and bring-up order: [§4 Getting Started](#4-getting-started).

## 3. Repo Structure

```
swiftroute-data-platform/
├── README.md
├── docs/                        <- design docs + evidence (§8 Documentation Index)
│   ├── 00_requirements.md       <- start here: navigation map by rubric category
│   ├── 01_engineering_fundamentals.md    <- Docker & Docker Compose
│   ├── 02_data_generator_offline.md      <- Data Generator: offline data problems
│   ├── 03_data_generator_streaming.md    <- Data Generator: streaming data problems
│   ├── 04_processing_jobs_spark.md       <- Processing Jobs: Spark (baseline vs optimized)
│   ├── 05_processing_jobs_flink.md       <- Processing Jobs: Flink (baseline vs optimized)
│   ├── 06_data_storage.md                <- Data Storage (compaction, indexing)
│   ├── 07_pipeline_orchestration.md      <- Pipeline Orchestration (DP1/DP2/DP3)
│   ├── 08_data_governance_datahub.md     <- Data Governance: DataHub
│   ├── 09_documentation_schema_design.md <- Documentation: schema design / DBeaver
│   ├── 10_novel_ideas.md                 <- Novel ideas (bonus, skipped)
│   ├── generator_usage.md       <- generator setup/usage (moved from generator/README.md)
│   ├── quality_report.md
│   └── img/
├── generator/                   <- Section 01: synthetic data generator
├── pipelines/                   <- Section 02: orchestration + processing code
│   ├── dags/                    <- Airflow DAGs (DP1, DP2, DP3)
│   ├── spark_jobs/               <- DP2/DP3 Spark jobs
│   ├── flink_jobs/               <- Flink SQL (baseline + optimized)
│   ├── streaming/                <- Kafka producer
│   └── datahub/                  <- lineage/schema/contract registration
└── infra/                       <- Docker Compose stacks (Airflow, Spark+Trino, Kafka+Flink, DataHub)
```

## 4. Getting Started

Ten containers across five Compose files, most **without** `restart: always`
(local-dev choice to save resources) - bring services up in dependency order
after any host restart:

```bash
# 1. Source-system simulation (MinIO) + generate data
cd generator
docker compose up -d
docker compose run --rm generator          # generates + uploads to MinIO

# 2. Orchestration + catalog + offline processing
cd ../infra
docker compose -f docker-compose.airflow.yml up -d    # Airflow UI :8081, iceberg-rest :8181
docker compose -f docker-compose.spark.yml up -d       # Spark UI :8083, Trino :8082, warehouse-postgres :5433

# 3. Streaming ingestion (optional - the batch DP1/DP2 path already satisfies
#    the "offline + streaming data paths must both exist" requirement without
#    this stack; Kafka+Flink is a real-time upgrade on top of that)
docker compose -f docker-compose.kafka.yml up -d       # Kafka :9094, Schema Registry :8085, Flink UI :8084
python ../pipelines/streaming/produce_traffic_events.py
docker exec flink-jobmanager /opt/flink/bin/sql-client.sh -f /opt/flink_jobs/kafka_to_iceberg.sql

# 4. Governance (optional, independent stack) -- bring up BEFORE triggering
#    DAGs below if you want the automatic lineage refresh to succeed; if
#    skipped, DP1/DP2/DP3 still run fine, just print a lineage-refresh warning
cd datahub
docker compose -f docker-compose.quickstart.yml up -d  # DataHub UI :9002 (datahub/datahub)
cd ../
docker compose -f docker-compose.datahub-emitter.yml up -d   # sidecar Airflow execs into
```

Then trigger Airflow DAGs in order (not yet wired as cross-DAG dependencies):
`dp1_ingest_bronze` → `dp2_silver_gold` → `dp3_features`. Each DAG's last task
re-registers DataHub lineage/schema automatically (§6) - no separate manual
`emit_lineage.py` run needed anymore.

Local-dev defaults only (`minioadmin`/`minioadmin`, `airflow`/`airflow`,
`datahub`/`datahub`) - see [§7](#7-status--scope) for the security posture
this implies.

## 5. Data Pipelines

| Pipeline | Purpose | Zone(s) | Detail |
|---|---|---|---|
| DP1 (`dp1_ingest_bronze`) | Pull offline sources from MinIO into Bronze (Iceberg), incremental by watermark | Bronze | [docs/07_pipeline_orchestration.md](docs/07_pipeline_orchestration.md) |
| Kafka + Flink (`kafka_to_iceberg.sql`) | Streaming traffic ingestion: Kafka (Avro) → Flink SQL → `bronze.traffic_events` | Bronze | [docs/05_processing_jobs_flink.md](docs/05_processing_jobs_flink.md) |
| DP2 (`dp2_silver_gold`) | Bronze → Silver (dims incl. SCD2 `dim_carrier`, facts, dedup) → Gold (`obt_shipment_risk`) | Silver, Gold | [docs/09_documentation_schema_design.md §2-4](docs/09_documentation_schema_design.md) |
| DP3 (`dp3_features`) | Point-in-time correct as-of join → `feat_shipment_traffic` | Feature store | [docs/09_documentation_schema_design.md §6](docs/09_documentation_schema_design.md) |

All three Airflow DAGs execute Spark jobs via `spark-submit` inside the
running `spark-master` container (over a mounted `docker.sock`), rather than
via a Spark client bundled into Airflow's own image.

## 6. Data Governance

DataHub (official quickstart stack, pinned `v1.5.0.6`) tracks lineage and a
minimal data contract (description, SLA target, owner) for all 14 tables
across Bronze/Silver/Gold/Feature zones, registered by
`pipelines/datahub/emit_lineage.py`. Every DP1/DP2/DP3 Airflow DAG runs this
as its final task (exec'd into the long-lived `datahub-emitter` sidecar,
`infra/docker-compose.datahub-emitter.yml`) - no separate manual step needed
anymore; a manual one-off run still works too (see the script's docstring).
Non-fatal: if DataHub/the sidecar isn't up, the task warns instead of failing
the pipeline. UI: `localhost:9002`. Detail:
[docs/08_data_governance_datahub.md](docs/08_data_governance_datahub.md).

## 7. System Status & Scope

System components currently implemented and verified end-to-end:

- ✅ **Synthetic Data Generator**: Offline Parquet tables + streaming JSON-lines traffic, verified against [`docs/quality_report.md`](docs/quality_report.md).
- ✅ **Lakehouse & Data Pipelines**: DP1 (Ingestion), DP2 (Silver/Gold Transformation, SCD2, OBT), and DP3 (Feature Store) running on Apache Iceberg REST Catalog over MinIO, Spark, and PostgreSQL warehouse.
- ✅ **Real-Time Streaming**: Real Kafka + Flink SQL ingestion pipeline with deduplication, 20-minute watermarking, and 15-minute tumbling windows ([`docs/05_processing_jobs_flink.md`](docs/05_processing_jobs_flink.md)).
- ✅ **Data Governance**: DataHub metadata management for end-to-end dataset lineage and contracts.

**Known local-dev limitations** (documented in [`docs/07_pipeline_orchestration.md` §3](docs/07_pipeline_orchestration.md)): Default local-dev credentials, no RBAC enabled, Airflow scheduler mounts host `docker.sock` for Spark submission. Hardening would be applied for production environments.

## 8. Documentation Index

Docs are organized to match the 10 rubric categories — see
[`docs/00_requirements.md`](docs/00_requirements.md) for the full navigation
map (rubric rows/points per file). Summary:

| Document | Covers |
|---|---|
| [`docs/00_requirements.md`](docs/00_requirements.md) | Navigation map: rubric category → doc file, status summary, open items |
| [`docs/01_engineering_fundamentals.md`](docs/01_engineering_fundamentals.md) | Docker & Docker Compose: generator image 2.59 GB → 873 MB, optimization steps |
| [`docs/02_data_generator_offline.md`](docs/02_data_generator_offline.md) | Offline schema, grain, injected data problems, label generation model |
| [`docs/03_data_generator_streaming.md`](docs/03_data_generator_streaming.md) | Streaming data design and injected problems (late arrivals, bursts, duplicates, gaps) |
| [`docs/04_processing_jobs_spark.md`](docs/04_processing_jobs_spark.md) | Spark baseline vs optimized: skew, compaction, broadcast-join risk, schema evolution, duplicates |
| [`docs/05_processing_jobs_flink.md`](docs/05_processing_jobs_flink.md) | Flink baseline vs optimized: dedup, watermark/late-arrival, burst, window processing, measured before/after |
| [`docs/06_data_storage.md`](docs/06_data_storage.md) | Storage design: compaction, indexing |
| [`docs/07_pipeline_orchestration.md`](docs/07_pipeline_orchestration.md) | DP1/DP2/DP3 DAGs, refresh & data quality, security basics |
| [`docs/08_data_governance_datahub.md`](docs/08_data_governance_datahub.md) | DataHub lineage, schema, and contract evidence |
| [`docs/09_documentation_schema_design.md`](docs/09_documentation_schema_design.md) | Schema rationale, dim/fact/OBT/feature-store design, DBeaver evidence, full ERD |
| [`docs/10_novel_ideas.md`](docs/10_novel_ideas.md) | Novel ideas (bonus, explicitly skipped) |
| [`docs/generator_usage.md`](docs/generator_usage.md) | Generator module: setup, usage, outputs |
| [`docs/quality_report.md`](docs/quality_report.md) | Generated data: design vs measured evidence |
