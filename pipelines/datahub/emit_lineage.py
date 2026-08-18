"""Register SwiftRoute's actual dataset lineage, schema, and minimal
data-contract metadata (description/owner/SLA) into DataHub, using the
low-level MetadataChangeProposal emitter API (works against any recent
DataHub GMS, no dataset-builder-class version coupling).

This is a one-shot re-registration reflecting the pipelines as actually
implemented (dp1_ingest_bronze, Kafka+Flink streaming traffic ingestion,
dp2_silver_gold, dp3_features) -- not auto-extracted lineage/schema (the
DATASETS/SCHEMAS tables below are transcribed by hand from each job's actual
table definitions, not introspected).

**Now invoked automatically by Airflow**: every DP1/DP2/DP3 DAG runs this as
its final task (`common/datahub_utils.py::run_emit_lineage`), which execs
this script inside the long-lived `datahub-emitter` container (see
`infra/docker-compose.datahub-emitter.yml`) rather than spinning up a fresh
container per run. It's a full idempotent re-emit each time, not a diff --
running it after any single DP doesn't require the others to have run first.

Manual one-off run (e.g. after editing DATASETS/SCHEMAS by hand, without
waiting for a DAG run) still works the same way, inside any container
attached to the `datahub_network` docker network with `acryl-datahub`
installed:
    docker run --rm --network datahub_network \\
        -v <this repo>/pipelines/datahub:/scripts \\
        python:3.11-slim bash -c \\
        "pip install -q acryl-datahub && python /scripts/emit_lineage.py"
"""
import time

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import DatahubRestEmitter
from datahub.metadata.schema_classes import (
    AuditStampClass,
    BooleanTypeClass,
    DateTypeClass,
    DatasetPropertiesClass,
    NumberTypeClass,
    OtherSchemaClass,
    OwnerClass,
    OwnershipClass,
    OwnershipTypeClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    StringTypeClass,
    TimeTypeClass,
    UpstreamClass,
    UpstreamLineageClass,
)

GMS_ENDPOINT = "http://datahub-gms-quickstart:8080"

# platform names chosen to reflect where data actually physically lives
ICEBERG = "iceberg"       # bronze.* / silver.* / feat.* -- all Iceberg REST catalog tables
POSTGRES = "postgres"     # gold.obt_shipment_risk -- warehouse-postgres

# (platform, name, description, sla, owner)
DATASETS = [
    (ICEBERG, "bronze.raw_shipments", "DP1 incremental ingest of shipments.parquet from MinIO src-logistics-offline. Incremental by created_ts watermark.", "<= 15 min from file arrival", "swiftroute-data-eng"),
    (ICEBERG, "bronze.raw_carriers", "DP1 full-snapshot ingest of carriers.parquet.", "<= 15 min from file arrival", "swiftroute-data-eng"),
    (ICEBERG, "bronze.raw_routes", "DP1 full-snapshot ingest of routes.parquet.", "<= 15 min from file arrival", "swiftroute-data-eng"),
    (ICEBERG, "bronze.raw_weather_events", "DP1 full-snapshot ingest of weather_events.parquet.", "<= 15 min from file arrival", "swiftroute-data-eng"),
    (ICEBERG, "bronze.traffic_events", "Kafka+Flink streaming ingest: producer replays src-logistics-traffic JSONL as Avro onto topic traffic_events, Flink SQL job appends into this table continuously (checkpoint-committed).", "near-real-time (Flink checkpoint interval, 30s)", "swiftroute-data-eng"),
    (ICEBERG, "silver.dim_carrier", "DP2 dimension with SCD2 (valid_from_ts/valid_to_ts/is_current) tracking carrier attribute changes over time.", "<= 30 min", "swiftroute-data-eng"),
    (ICEBERG, "silver.dim_route", "DP2 dimension, full refresh, one row per route.", "<= 30 min", "swiftroute-data-eng"),
    (ICEBERG, "silver.dim_region", "DP2 dimension, full refresh, distinct region names across shipments+routes.", "<= 30 min", "swiftroute-data-eng"),
    (ICEBERG, "silver.dim_service_tier", "DP2 dimension, full refresh, distinct service tiers.", "<= 30 min", "swiftroute-data-eng"),
    (ICEBERG, "silver.dim_date", "DP2 calendar dimension spanning the shipments date range.", "<= 30 min", "swiftroute-data-eng"),
    (ICEBERG, "silver.fact_shipment", "DP2 fact: shipments deduped by shipment_id (keep max created_ts), joined to dim surrogate keys. declared_value_known flags pre-2025-04-01 schema evolution.", "<= 30 min", "swiftroute-data-eng"),
    (ICEBERG, "silver.fact_weather_episode", "DP2 fact: one row per weather episode, joined to dim_region.", "<= 30 min", "swiftroute-data-eng"),
    (ICEBERG, "feat.feat_shipment_traffic", "DP3 offline feature table: point-in-time correct as-of join of the most recent traffic reading at or before each shipment's pickup_ts.", "<= 60 min", "swiftroute-data-eng"),
    (POSTGRES, "obt_shipment_risk", "DP2 Gold OBT in warehouse-postgres: one row per shipment, denormalized for BI/ML. Full overwrite each run.", "<= 30 min", "swiftroute-data-eng"),
]

# (platform, downstream, [(platform, upstream), ...])
LINEAGE = [
    (ICEBERG, "silver.dim_carrier", [(ICEBERG, "bronze.raw_carriers")]),
    (ICEBERG, "silver.dim_route", [(ICEBERG, "bronze.raw_routes")]),
    (ICEBERG, "silver.dim_region", [(ICEBERG, "bronze.raw_shipments"), (ICEBERG, "bronze.raw_routes")]),
    (ICEBERG, "silver.dim_service_tier", [(ICEBERG, "bronze.raw_shipments")]),
    (ICEBERG, "silver.dim_date", [(ICEBERG, "bronze.raw_shipments")]),
    (ICEBERG, "silver.fact_shipment", [
        (ICEBERG, "bronze.raw_shipments"),
        (ICEBERG, "silver.dim_carrier"),
        (ICEBERG, "silver.dim_route"),
        (ICEBERG, "silver.dim_region"),
        (ICEBERG, "silver.dim_service_tier"),
    ]),
    (ICEBERG, "silver.fact_weather_episode", [(ICEBERG, "bronze.raw_weather_events"), (ICEBERG, "silver.dim_region")]),
    (POSTGRES, "obt_shipment_risk", [
        (ICEBERG, "silver.fact_shipment"),
        (ICEBERG, "silver.dim_carrier"),
        (ICEBERG, "silver.dim_route"),
        (ICEBERG, "silver.dim_region"),
        (ICEBERG, "silver.dim_service_tier"),
    ]),
    (ICEBERG, "feat.feat_shipment_traffic", [
        (ICEBERG, "silver.fact_shipment"),
        (ICEBERG, "silver.dim_region"),
        (ICEBERG, "bronze.traffic_events"),
    ]),
]

# field type shorthand -> DataHub SchemaFieldDataType class + native type label.
# Kept as a small lookup instead of importing every *TypeClass at every call
# site -- these are the only primitive kinds this schema actually uses.
STR, NUM, BOOL, TS, DT = "string", "number", "boolean", "timestamp", "date"
_TYPE_CLASS = {
    STR: StringTypeClass,
    NUM: NumberTypeClass,
    BOOL: BooleanTypeClass,
    TS: TimeTypeClass,
    DT: DateTypeClass,
}

# (platform, name) -> [(field_path, type, description-or-None), ...]
# Column lists/types/descriptions transcribed from the actual table
# definitions (dp1_ingest_bronze.py TABLE_COLS, dp2_dim_fact.py/dp2_obt.py/
# dp3_features.py column selects), not auto-introspected.
SCHEMAS = {
    (ICEBERG, "bronze.raw_shipments"): [
        ("shipment_id", STR, "natural key, ~12k unique, 1.5% re-ingested duplicates"),
        ("pickup_ts", TS, "event time"),
        ("origin_region", STR, None),
        ("dest_region", STR, None),
        ("service_tier", STR, "economy | express"),
        ("carrier_id", STR, None),
        ("route_id", STR, None),
        ("weight_kg", NUM, "MAR missing, correlated with service_tier"),
        ("volume_cm3", NUM, "MAR missing, co-missing with weight_kg"),
        ("declared_value", NUM, "null before 2025-04-01 (schema evolution)"),
        ("is_business", BOOL, None),
        ("created_ts", TS, "ingest time; dedup keeps max per shipment_id"),
        ("ingest_date", DT, "Iceberg partition column"),
    ],
    (ICEBERG, "bronze.raw_carriers"): [
        ("carrier_id", STR, None),
        ("carrier_name", STR, None),
        ("reliability_score", NUM, None),
        ("max_daily_capacity", NUM, None),
        ("tier_coverage", STR, None),
        ("n_active_routes", NUM, None),
        ("base_cost", NUM, None),
        ("surcharge_rate", NUM, None),
        ("payment_terms", STR, None),
        ("ingest_date", DT, "full-snapshot partition; latest read on every DP2 run"),
    ],
    (ICEBERG, "bronze.raw_routes"): [
        ("route_id", STR, None),
        ("origin_region", STR, None),
        ("dest_region", STR, None),
        ("distance_km", NUM, None),
        ("n_depot_hops", NUM, None),
        ("n_major_cities_on_route", NUM, None),
        ("historical_delay_rate", NUM, None),
        ("avg_transit_days", NUM, None),
        ("ingest_date", DT, "full-snapshot partition; latest read on every DP2 run"),
    ],
    (ICEBERG, "bronze.raw_weather_events"): [
        ("weather_event_id", STR, None),
        ("region", STR, None),
        ("event_type", STR, None),
        ("severity", STR, None),
        ("start_date", DT, None),
        ("end_date", DT, None),
        ("ingest_date", DT, "full-snapshot partition; latest read on every DP2 run"),
    ],
    (ICEBERG, "bronze.traffic_events"): [
        ("event_id", STR, "2% duplicate rate (provider retries)"),
        ("event_timestamp", TS, "event time"),
        ("created_ts", TS, "arrival time; late 6% baseline / 18% peak"),
        ("region", STR, None),
        ("congestion_level", NUM, None),
        ("incident_type", STR, "none | accident | closure | roadwork"),
        ("incident_severity", NUM, "null when incident_type = none"),
    ],
    (ICEBERG, "silver.dim_carrier"): [
        ("carrier_key", NUM, "surrogate key"),
        ("carrier_id", STR, "natural key"),
        ("carrier_name", STR, None),
        ("reliability_score", NUM, None),
        ("max_daily_capacity", NUM, None),
        ("tier_coverage", STR, None),
        ("n_active_routes", NUM, None),
        ("base_cost", NUM, None),
        ("surcharge_rate", NUM, None),
        ("payment_terms", STR, None),
        ("valid_from_ts", TS, "SCD2"),
        ("valid_to_ts", TS, "SCD2, null while current"),
        ("is_current", BOOL, "SCD2, exactly one true row per carrier_id"),
    ],
    (ICEBERG, "silver.dim_route"): [
        ("route_key", NUM, "surrogate key"),
        ("route_id", STR, "natural key"),
        ("origin_region", STR, None),
        ("dest_region", STR, None),
        ("distance_km", NUM, None),
        ("n_depot_hops", NUM, None),
        ("n_major_cities_on_route", NUM, None),
        ("historical_delay_rate", NUM, None),
        ("avg_transit_days", NUM, None),
    ],
    (ICEBERG, "silver.dim_region"): [
        ("region_key", NUM, "surrogate key"),
        ("region_name", STR, "distinct across shipments + routes origin/dest"),
    ],
    (ICEBERG, "silver.dim_service_tier"): [
        ("service_tier_key", NUM, "surrogate key"),
        ("service_tier", STR, "distinct values from shipments"),
    ],
    (ICEBERG, "silver.dim_date"): [
        ("date_key", DT, None),
        ("year", NUM, None),
        ("month", NUM, None),
        ("day", NUM, None),
        ("day_of_week", NUM, None),
        ("is_weekend", BOOL, None),
    ],
    (ICEBERG, "silver.fact_shipment"): [
        ("shipment_id", STR, "deduped, one row per shipment"),
        ("pickup_ts", TS, None),
        ("created_ts", TS, "max created_ts kept after dedup"),
        ("carrier_key", NUM, "FK -> dim_carrier"),
        ("route_key", NUM, "FK -> dim_route"),
        ("origin_region_key", NUM, "FK -> dim_region"),
        ("dest_region_key", NUM, "FK -> dim_region"),
        ("service_tier_key", NUM, "FK -> dim_service_tier"),
        ("weight_kg", NUM, None),
        ("volume_cm3", NUM, None),
        ("declared_value", NUM, None),
        ("is_business", BOOL, None),
        ("declared_value_known", BOOL, "true iff pickup_ts >= 2025-04-01 (schema evolution flag)"),
    ],
    (ICEBERG, "silver.fact_weather_episode"): [
        ("weather_event_id", STR, None),
        ("region_key", NUM, "FK -> dim_region"),
        ("event_type", STR, None),
        ("severity", STR, None),
        ("start_date", DT, None),
        ("end_date", DT, None),
    ],
    (ICEBERG, "feat.feat_shipment_traffic"): [
        ("shipment_id", STR, None),
        ("event_timestamp", TS, "= pickup_ts; point-in-time the feature is valid as of"),
        ("traffic_congestion_level", NUM, "null if no reading at/before pickup_ts"),
        ("traffic_reading_ts", TS, "always <= event_timestamp; the as-of join's correctness invariant"),
        ("traffic_incident_type", STR, None),
        ("created_ts", TS, "feature computation time"),
    ],
    (POSTGRES, "obt_shipment_risk"): [
        ("shipment_id", STR, "grain: one row per shipment"),
        ("pickup_ts", TS, None),
        ("carrier_name", STR, None),
        ("reliability_score", NUM, None),
        ("origin_region_name", STR, None),
        ("dest_region_name", STR, None),
        ("distance_km", NUM, None),
        ("historical_delay_rate", NUM, None),
        ("avg_transit_days", NUM, None),
        ("service_tier", STR, None),
        ("weight_kg", NUM, None),
        ("volume_cm3", NUM, None),
        ("declared_value", NUM, None),
        ("declared_value_known", BOOL, None),
        ("is_business", BOOL, None),
    ],
}


def main():
    emitter = DatahubRestEmitter(gms_server=GMS_ENDPOINT)
    audit = AuditStampClass(time=int(time.time() * 1000), actor="urn:li:corpuser:swiftroute-data-eng")

    for platform, name, description, sla, owner in DATASETS:
        urn = make_dataset_urn(platform=platform, name=name, env="PROD")

        props = DatasetPropertiesClass(
            description=description,
            customProperties={"sla": sla},
        )
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=props))

        ownership = OwnershipClass(owners=[
            OwnerClass(owner=f"urn:li:corpuser:{owner}", type=OwnershipTypeClass.TECHNICAL_OWNER)
        ])
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=ownership))
        print(f"registered dataset: {urn}")

    for platform, name, upstreams in LINEAGE:
        downstream_urn = make_dataset_urn(platform=platform, name=name, env="PROD")
        upstream_list = [
            UpstreamClass(
                dataset=make_dataset_urn(platform=up_platform, name=up_name, env="PROD"),
                type="TRANSFORMED",
            )
            for up_platform, up_name in upstreams
        ]
        lineage = UpstreamLineageClass(upstreams=upstream_list)
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=downstream_urn, aspect=lineage))
        print(f"registered lineage: {name} <- {[u for _, u in upstreams]}")

    for (platform, name), fields in SCHEMAS.items():
        urn = make_dataset_urn(platform=platform, name=name, env="PROD")
        schema_fields = [
            SchemaFieldClass(
                fieldPath=field_path,
                type=SchemaFieldDataTypeClass(type=_TYPE_CLASS[ftype]()),
                nativeDataType=ftype,
                description=description,
            )
            for field_path, ftype, description in fields
        ]
        schema = SchemaMetadataClass(
            schemaName=name,
            platform=f"urn:li:dataPlatform:{platform}",
            version=0,
            created=audit,
            lastModified=audit,
            hash="",
            platformSchema=OtherSchemaClass(rawSchema=""),
            fields=schema_fields,
        )
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=schema))
        print(f"registered schema: {urn} ({len(schema_fields)} fields)")

    emitter.flush()
    print("Done.")


if __name__ == "__main__":
    main()
