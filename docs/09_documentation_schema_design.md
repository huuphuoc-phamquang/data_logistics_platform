# 09. Documentation — Schema Design / DBeaver (rubric rows 40-44)

## 1. Goal

Business-ready Gold model for delay-risk analytics and ML feature serving,
plus implemented data pipelines (Airflow) with lineage visibility (DataHub,
see [`08_data_governance_datahub.md`](08_data_governance_datahub.md)).

- **Approach:** Fact-Dimension + OBT + feature tables.
- **Storage:** Bronze + Silver on **Iceberg (REST catalog) over MinIO** (lakehouse,
  Bronze migrated from Delta - see §1.4; namespaces `bronze`, `silver`); Gold
  (`obt_shipment_risk`) in a dedicated **PostgreSQL warehouse**
  (`warehouse-postgres`, separate from Airflow's own metadata Postgres).
- **Schema naming (row 44):** Bronze `raw_`, Silver `dim_` / `fact_`,
  Feature `feat_`, Gold `obt_` (see §5 below for the full picture across all
  three physical stores). This deviates from the single-Gold-schema
  `dim_/fact_/obt_/feat_` + Silver-`stg_` pattern in the sample design doc -
  deliberately: SwiftRoute splits what the sample treats as one "Gold"
  schema across 3 physically distinct stores (Iceberg `silver.*` for the
  business-modeled dimensional layer, Iceberg `feat.*` as its own
  feature-store namespace so DP3 has a clean read boundary, and a dedicated
  Postgres warehouse for `obt_*` since Gold is BI/JDBC-facing per the
  multi-engine rationale below). No `stg_`-prefixed staging zone exists
  because Bronze -> Silver goes straight to the modeled dimensional tables
  in one Spark pass (DP2) - there's no separately-persisted "cleaned but
  not yet modeled" intermediate to name. The rubric's own wording
  ("prefix or similar") is read as tolerating this: `dim_/fact_` still
  marks the modeled layer, `obt_/feat_` still marks Gold-facing outputs,
  just spread across the stores each is actually served from.
- **Processing:** Spark (offline, DP1/DP2/DP3, see
  [`04_processing_jobs_spark.md`](04_processing_jobs_spark.md)), Flink
  (streaming traffic, see
  [`05_processing_jobs_flink.md`](05_processing_jobs_flink.md)).
- **Orchestration:** Airflow (see
  [`07_pipeline_orchestration.md`](07_pipeline_orchestration.md)); connections
  & variables centralized in Airflow.

### 1.1 Input data profile (measured, not estimated)

Source: [generator quality report](quality_report.md);
volumes measured from the actual MinIO buckets.

**Offline sources - bucket `src-logistics-offline` (batch, daily):**

| Dataset | Rows | Size | Grain | Key timestamps |
|---|---|---|---|---|
| shipments.parquet | 12,178 (12,000 unique; 1.5% re-ingested dups) | 432 KB | one per shipment | pickup_ts (event), created_ts (ingest) |
| carriers.parquet | 8 | 8 KB | one per carrier | - (SCD candidate) |
| routes.parquet | 40 | 8 KB | one per route | - |
| weather_events.parquet | 88 | 8 KB | one per episode | start_date/end_date (range) |

- Arrival pattern: full-snapshot drop per source, refreshed daily (simulated).
- ~22.5 new shipments/day at steady state (12,000 / 540 days).

**Streaming source - bucket `src-logistics-traffic` (hourly files, replayable):**

| Property | Value |
|---|---|
| Events | 497,515 over 540 days (~921/day) |
| Files | 12,961 (`date=YYYY-MM-DD/hour=HH.jsonl`, ordered by arrival/created_ts) |
| Size | 122 MB total |
| Baseline rate | 32 events/hour (8 regions × 4 windows) |
| Burst rate | ~10x during incidents (17.5% of events sit in incident windows) |

**Known data issues (see
[`02_data_generator_offline.md`](02_data_generator_offline.md)/
[`03_data_generator_streaming.md`](03_data_generator_streaming.md), all
deliberately injected):**

| Issue | Where | Magnitude |
|---|---|---|
| Duplicates | shipments (same shipment_id, later created_ts) | 1.5% |
| Duplicates | traffic (same event_id, provider retry) | 2.0% |
| Missing (MAR) | weight_kg + volume_cm3 together, worse for express | 1.5% / 6% |
| Schema evolution | declared_value, is_business null before 2025-04-01 | first ~40% of timeline |
| Skew | 44.8% of shipments on London/South_East corridors | join/aggregation hot keys |
| High cardinality | shipment_id ~12k unique; route×carrier×day join keys | - |
| Late arrivals | traffic, worse at rush hour/incident | 6% / 18%, 5-60 min |
| Out-of-order | traffic (consequence of late arrivals) | ~10% |
| Sensor gaps | traffic missing region-windows | 1% |

### 1.2 Assumptions

- Business objective: reliable, query-efficient Gold datasets for delay-risk
  BI and downstream ML training/scoring.
- Historical data is a one-time backfill (540-day replay); after that the
  system runs incrementally (daily offline snapshot + hourly stream files).
- Explainability, full governance: out of scope this phase (minimum lineage
  + contracts via DataHub are IN scope per rubric).

### 1.3 SLA targets (initial; final achieved values reported after implementation)

| Target | Value |
|---|---|
| Bronze ingest freshness | <= 15 min from file arrival |
| Silver freshness | <= 30 min |
| Gold fact/OBT freshness | <= 30 min |
| feat_ offline tables | <= 60 min |
| feat_ streaming tables | <= 15 min |
| Scheduled-run success rate | >= 99%/week |

### 1.4 Trade-off: Delta Lake (path-based) vs Iceberg (REST catalog)

Bronze started on Delta Lake (`write_deltalake`/`DeltaTable`, path-based, no
server). Migrated to Iceberg with a REST catalog (`iceberg-rest`, service in
`infra/docker-compose.airflow.yml`) before Silver/Gold were built, to avoid
retrofitting a catalog under multiple already-built consumers later.

| | Delta Lake (path-based) | Iceberg + REST catalog |
|---|---|---|
| Moving parts | None - client library talks straight to `s3://bucket/path` | +1 service (`iceberg-rest`) that must be up and correctly configured |
| Multi-engine access | Each engine (Spark, Trino, Flink, Airflow) needs its own compatible reader talking to the same path; no shared point of coordination | One catalog is the single source of truth for table location/schema/snapshot - every engine resolves `bronze.raw_x` the same way, no physical path leaks into pipeline code |
| Schema evolution / time travel | Supported but per-engine, less standardized across the stack we're building | Native, catalog-tracked (`table.schema()`, snapshot history) |
| Operational risk | Lower - one less thing to misconfigure | Higher - REST catalog requires explicit catalog URL and S3 client configuration |

**Why migrate**: Silver (Spark) and later Trino/Flink all need to read
Bronze consistently via a single catalog interface. Migrating early ensures all query engines resolve tables identically without hardcoding physical paths into pipeline code.

## 2. Dimension Tables (DP2, `pipelines/spark_jobs/dp2_dim_fact.py`)

`silver.dim_carrier` (**SCD2**: `carrier_key` surrogate + `valid_from_ts`/
`valid_to_ts`/`is_current`, closes out and re-versions a row when any tracked
attribute changes - reliability_score changing is the drift scenario this
was built to support), `dim_route`, `dim_region` (distinct region names
across shipments+routes), `dim_service_tier`, `dim_date` (calendar range
from `shipments.pickup_ts`). All except `dim_carrier` are full-refresh
(`createOrReplace()`), no SCD2.

Known limitation (not yet fixed): the non-SCD2 dims re-generate surrogate keys
via `monotonically_increasing_id()` on every run with no continuity against
the previous run's keys - safe within a single pipeline run (fact/OBT rebuild
right after against the same fresh keys) but unsafe for anything that persists
a key value across runs. Acceptable for current scope; would need a stable
key (e.g. hash of the natural key) before anything depends on cross-run key
stability.

## 3. Fact Tables (DP2, `pipelines/spark_jobs/dp2_dim_fact.py`)

`silver.fact_shipment`: reads Bronze **incrementally accumulated** (all
`ingest_date` partitions, not just the latest - DP1's `raw_shipments` is
incremental, unlike the full-snapshot dimension sources), dedupes by
`shipment_id` keeping max `created_ts` (handles the known 1.5% duplicate
rate), joins in dim surrogate keys, and adds `declared_value_known` (boolean)
to represent the pre-2025-04-01 schema-evolution nulls explicitly rather than
conflating "field didn't exist yet" with "genuinely missing".
`silver.fact_weather_episode` built. `silver.fact_traffic_window` built
directly by the Flink job itself (`pipelines/flink_jobs/traffic_window_agg.sql`)
rather than by Spark: dedup + watermark + 15-min TUMBLE window aggregation of
the traffic stream. See [`05_processing_jobs_flink.md`](05_processing_jobs_flink.md) for
the full design and measured evidence.

## 4. OBT (DP2, `pipelines/spark_jobs/dp2_obt.py`)

`obt_shipment_risk` in `warehouse-postgres` (JDBC write, full overwrite each
run) - one row per shipment, denormalized carrier/route/region/service-tier
context, kept at shipment grain (nothing finer joined in, so no SUM
double-counting risk). Verified: 12,000 rows (matches deduped shipment count).

## 5. Naming convention across zones (row 44)

Table names carry the naming convention directly: `raw_*` (Bronze),
`dim_*`/`fact_*` (Silver), `feat_*` (Feature), `obt_*` (Gold) - visible in
the DBeaver screenshots below without any extra formatting needed.

## 6. Feature Store (DP3, `pipelines/spark_jobs/dp3_features.py`, row 42)

`feat.feat_shipment_traffic`: for each shipment, an as-of join to the most
recent `bronze.traffic_events` reading for its origin region **at or before**
`pickup_ts` - never a later reading, which would leak information a
real-time predictor would not have had yet. Implemented as a non-equi join
(`traffic.event_timestamp <= shipment.pickup_ts`) + `row_number()` window
picking the latest match per shipment; noted in the code as fine at this
data scale (~500K traffic rows, ~12K shipments) but would need
bucketing/range-join tuning at larger scale. Columns named `event_timestamp`
(= `pickup_ts`, the point in time the feature is valid as of) and
`created_ts` per the feature-store naming convention (rubric line item -
the two required columns row 42 asks for). Traffic itself lands in Bronze
via Kafka+Flink, see
[`05_processing_jobs_flink.md`](05_processing_jobs_flink.md). Verified:
12,000 rows, 0% missing traffic readings, `traffic_reading_ts <=
event_timestamp` holds for every row.

## 7. Documentation: Schema Visualization (DBeaver, rows 40-44)

DBeaver connects to two engines: **Trino** (`localhost:8082`, catalog
`iceberg`) for Bronze/Silver/Feature, and **PostgreSQL** directly
(`localhost:5433`, `swiftroute_warehouse`) for Gold - Iceberg has no native
JDBC driver DBeaver can browse directly, so Trino is the SQL bridge.

**Tables across all zones (row 40)**:

![DBeaver Database Navigator: bronze/feat/silver schemas under Trino's iceberg catalog, plus the silver schema's table list](img/dbeaver-all-zones.png)

![DBeaver Navigator showing both connections side by side (Iceberg bronze/feat/silver + Postgres warehouse), with obt_shipment_risk's column diagram](img/dbeaver-gold-obt.png)

**SCD2 (`dim_carrier`, row 41)**:

![DBeaver Data tab: dim_carrier showing carrier_id, valid_from_ts, valid_to_ts, is_current](img/dbeaver-dim-carrier-scd2.png)

All 8 rows currently show `is_current = true` and `valid_to_ts = NULL` -
the SCD2 columns exist and are correctly populated, but no carrier
attribute has actually changed across runs yet in this data, so there's no
closed/historical version (`is_current = false`, `valid_to_ts` set) to
show alongside it. The mechanism (`build_dim_carrier_scd2` in
`dp2_dim_fact.py`) closes the old row and opens a new one when a tracked
column changes - verified by code, not yet observed in this data.

**Dim-fact relationship (row 43)**: Iceberg's REST catalog doesn't enforce FK
constraints, so DBeaver's auto-generated ER Diagram shows no relationship
lines for `fact_shipment`. Demonstrated instead with an explicit join
through all 4 surrogate keys:

![DBeaver SQL Editor: JOIN fact_shipment to dim_carrier/dim_route/dim_region/dim_service_tier via surrogate keys, 20 rows returned](img/dbeaver-dim-fact-relationship.png)

```sql
SELECT f.shipment_id, f.pickup_ts, c.carrier_name, r.distance_km,
       reg.region_name AS origin_region, st.service_tier
FROM iceberg.silver.fact_shipment f
JOIN iceberg.silver.dim_carrier c ON f.carrier_key = c.carrier_key
JOIN iceberg.silver.dim_route r ON f.route_key = r.route_key
JOIN iceberg.silver.dim_region reg ON f.origin_region_key = reg.region_key
JOIN iceberg.silver.dim_service_tier st ON f.service_tier_key = st.service_tier_key
LIMIT 20;
```

## 8. Full entity-relationship diagram

ASCII version of the entity relationships shown in §7 above
(`dim-fact relationship`). Iceberg's REST catalog does not enforce FK
constraints -- these edges are logical relationships maintained by
`pipelines/spark_jobs/dp2_dim_fact.py` and gated by the Airflow task
`validate_silver` (see
[`07_pipeline_orchestration.md`](07_pipeline_orchestration.md); fails if any
`fact_shipment` row has a null dim key).

```
                dim_carrier        dim_route         dim_region        dim_service_tier
               (carrier_key PK)   (route_key PK)    (region_key PK)   (service_tier_key PK)
                      ^                 ^              ^      ^                ^
                      |                 |              |      |                |
          carrier_key |     route_key   |   origin_    |      | dest_          | service_tier_key
                      |                 |   region_key |      | region_key     |
                      |                 |              |      |                |
                      +-----------------+--------------+------+----------------+
                                                |
                                      +--------------------+
                                      |   fact_shipment    |
                                      |  (shipment_id PK)  |
                                      +--------------------+
                                                |
                                                | dp2_obt.py: LEFT JOIN fact_shipment
                                                | + all 5 dims, denormalize
                                                | -> JDBC overwrite each Airflow run
                                                v
                                  +--------------------------------+
                                  |       obt_shipment_risk         |
                                  |   (Gold, warehouse-postgres --  |
                                  |    separate DB, not Iceberg)    |
                                  +--------------------------------+
```

### FK edges (fact_shipment -> dims)

| FK column (fact_shipment) | -> | Dim table | PK column |
|---|---|---|---|
| `carrier_key` | -> | `dim_carrier` | `carrier_key` |
| `route_key` | -> | `dim_route` | `route_key` |
| `origin_region_key` | -> | `dim_region` | `region_key` |
| `dest_region_key` | -> | `dim_region` | `region_key` |
| `service_tier_key` | -> | `dim_service_tier` | `service_tier_key` |

`dim_region` is joined twice (aliased) since a shipment has both an origin
and a destination region.

### Entity attributes

**dim_carrier** (SCD2: `valid_from_ts`/`valid_to_ts`/`is_current`)
`carrier_key` (PK), `carrier_id`, `carrier_name`, `reliability_score`,
`max_daily_capacity`, `tier_coverage`, `n_active_routes`, `base_cost`,
`surcharge_rate`, `payment_terms`, `valid_from_ts`, `valid_to_ts`, `is_current`

**dim_route**
`route_key` (PK), `route_id`, `origin_region`, `dest_region`, `distance_km`,
`n_depot_hops`, `n_major_cities_on_route`, `historical_delay_rate`,
`avg_transit_days`

**dim_region**
`region_key` (PK), `region_name`

**dim_service_tier**
`service_tier_key` (PK), `service_tier`

**fact_shipment**
`shipment_id` (PK), `pickup_ts`, `created_ts`, `carrier_key` (FK),
`route_key` (FK), `origin_region_key` (FK), `dest_region_key` (FK),
`service_tier_key` (FK), `weight_kg`, `volume_cm3`, `declared_value`,
`declared_value_known`, `is_business`

**obt_shipment_risk** (Gold, `warehouse-postgres`, full overwrite every run,
row count validated == `fact_shipment`)
`shipment_id`, `pickup_ts`, `carrier_name`, `reliability_score`,
`origin_region_name`, `dest_region_name`, `distance_km`,
`historical_delay_rate`, `avg_transit_days`, `service_tier`, `weight_kg`,
`volume_cm3`, `declared_value`, `declared_value_known`, `is_business`
