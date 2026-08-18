# SwiftRoute Data Generator - Setup & Usage

Synthetic data generator simulating a UK parcel delivery network.

## Table of Contents

- [1. Business Domain](#1-business-domain)
- [2. System Deployment Diagram](#2-system-deployment-diagram)
- [3. Repo Structure](#3-repo-structure)
- [4. Setup](#4-setup)
- [5. Usage](#5-usage)
- [6. Outputs](#6-outputs)
- [7. Documentation](#7-documentation)

## 1. Business Domain

**SwiftRoute Logistics** is a simulated UK parcel delivery network: 8 regions, 8 carriers, 40 routes, ~12,000 shipments over 540 days. The business problem: predict **delivery delay risk at pickup time** so Operations can intervene on the **top-15% riskiest shipments**.

This module simulates the company's upstream data sources:

- **Offline sources**: shipments, carriers, routes, weather events - Parquet tables.
- **Streaming source**: regional traffic conditions - one event per region per 15-minute window, delivered as hourly JSON-lines files with realistic stream anomalies (late arrivals, bursts, duplicates, sensor gaps).

Labels (`is_delayed`) are generated from a calibrated log-odds model over carrier reliability, weather, live traffic, distance, service tier, and seasonality (LR val AUC ≈ 0.84). Full design rationale: [`02_data_generator_offline.md`](02_data_generator_offline.md).

## 2. System Deployment Diagram

Two deployable units, connected by the compose network:

```mermaid
flowchart LR
    subgraph docker["Docker Compose"]
        GEN["Generator container<br/>(swiftroute-gen:optimized)"]
        MINIO[("MinIO<br/>source-system object store<br/>:9000 API / :9001 console")]
    end
    HOST["Host volume<br/>./data, ./reports"]
    DEV["Developer / downstream pipelines<br/>(Section 02: DP1 ingestion)"]

    GEN -- "1: parquet tables + hourly jsonl<br/>(generated data)" --> MINIO
    GEN -- "2: local copies + quality report" --> HOST
    MINIO -- "3: pull-based ingestion<br/>(bronze zone, Section 02)" --> DEV
    DEV -- "0: docker compose run generator<br/>(trigger, no data)" --> GEN
```

Notes:
- Arrows follow **data flow**, numbered by sequence; arrow 0 is a trigger call
  (no data payload).
- The generator-internal `_traffic_ground_truth.parquet` never leaves the
  host volume - it does not exist in the simulated real world (labels only).
- Downstream consumers must pull from **MinIO**, never from `./data`.

## 3. Repo Structure

```
generator/
├── Dockerfile                   <- optimized multistage image (873 MB)
├── Dockerfile.baseline          <- naive image kept for comparison (2.59 GB)
├── docker-compose.yml           <- MinIO + generator services
├── requirements.txt             <- dev dependencies (incl. pytest)
├── requirements-runtime.txt     <- image dependencies (no test tooling)
├── config/
│   └── generator_config.yaml    <- every design decision as a parameter
├── src/swiftroute_gen/
│   ├── offline/                 <- carriers, routes, weather_events, shipments
│   ├── streaming/               <- traffic stream (hourly jsonl + ground truth)
│   ├── generate_all.py          <- container entrypoint, dependency order
│   ├── load_to_source.py        <- upload to MinIO (source-system boundary)
│   ├── quality_report.py        <- re-measures every injected data problem
│   ├── calibration_check.py     <- Bayes ceiling + LR sanity model
│   └── utils.py                 <- config loading, seeded RNG
├── data/                        <- generated outputs (gitignored)
└── tests/
```

## 4. Setup

```bash
# local development
python -m venv .venv && .venv\Scripts\activate    # Windows
pip install -r requirements.txt

# infrastructure (MinIO)
docker compose up -d
```

## 5. Usage

**Everything in one container run** (generates all data, writes the quality
report, uploads to MinIO):

```bash
docker compose run --rm generator
```

**Or step by step, locally** (dependency order matters - labels need every
upstream signal):

```bash
python -m swiftroute_gen.offline.carriers
python -m swiftroute_gen.offline.routes
python -m swiftroute_gen.offline.weather_events
python -m swiftroute_gen.streaming.traffic      # before shipments!
python -m swiftroute_gen.offline.shipments
python -m swiftroute_gen.quality_report
python -m swiftroute_gen.calibration_check      # expect val AUC ~0.84
python -m swiftroute_gen.load_to_source         # requires MinIO up
```

All parameters live in `config/generator_config.yaml`; `random_seed: 42`
makes every run byte-reproducible.

## 6. Outputs

| Where | What |
|---|---|
| MinIO `src-logistics-offline` | 4 Parquet tables (shipments, carriers, routes, weather_events) |
| MinIO `src-logistics-traffic` | 12,961 hourly stream files `date=YYYY-MM-DD/hour=HH.jsonl`, ordered by arrival time |
| [`quality_report.md`](quality_report.md) | every injected data problem re-measured from the outputs |
| `data/` (local only) | working copies + generator-internal ground truth |

MinIO console: http://localhost:9001 (local-dev credentials
`minioadmin`/`minioadmin`; override via `MINIO_ROOT_USER`/`MINIO_ROOT_PASSWORD`).

## 7. Documentation

- [Design document — offline](02_data_generator_offline.md) - schema, grain, injected problems, label model, trade-offs
- [Design document — streaming](03_data_generator_streaming.md) - streaming design, injected problems
- [Docker optimization](01_engineering_fundamentals.md) - 2.59 GB → 873 MB (-66%)
- [Quality report](quality_report.md) - design vs measured evidence
