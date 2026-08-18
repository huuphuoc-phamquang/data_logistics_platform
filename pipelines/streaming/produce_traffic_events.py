"""S1: "simulated streaming" -- replay the generator's hourly traffic JSONL files
(already sitting in MinIO bucket `src-logistics-traffic`, same source DP1b batch-reads)
onto the Kafka topic `traffic_events`, Avro-encoded via Schema Registry.

Pattern reused from l7_ingestion_layer/optional/avro_schema/producer.py (confluent_kafka
AvroSerializer + SchemaRegistryClient, inline Avro schema string).

"Simulated" because we replay all 12,961 files back-to-back as fast as Kafka accepts
them, not with real wall-clock delays matching the original event_timestamp spacing --
event-time semantics for windowing/watermarks in the Flink job still come from the
`event_timestamp` field in each record, not from wall-clock arrival time here.

Run from a container with network access to `kafka:19092` / `schema-registry:8081`
(the `infra_default` network) and to MinIO (`host.docker.internal:9000`), e.g.:
    docker run --rm --network infra_default \\
        -v <repo>/pipelines/streaming:/scripts \\
        python:3.11-slim bash -c \\
        "pip install -q confluent-kafka[avro] boto3 && python /scripts/produce_traffic_events.py"
"""
import json

import boto3

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka import Producer

SOURCE_BUCKET = "src-logistics-traffic"
MINIO_ENDPOINT = "http://host.docker.internal:9000"
KAFKA_BOOTSTRAP = "kafka:19092"
SCHEMA_REGISTRY_URL = "http://schema-registry:8081"
TOPIC = "traffic_events"

TRAFFIC_EVENT_SCHEMA_STR = json.dumps({
    "type": "record",
    "name": "TrafficEvent",
    "namespace": "com.swiftroute",
    "fields": [
        {"name": "event_id", "type": "string"},
        {"name": "event_timestamp", "type": "string"},
        {"name": "created_ts", "type": "string"},
        {"name": "region", "type": "string"},
        {"name": "congestion_level", "type": "double"},
        {"name": "incident_type", "type": "string"},
        {"name": "incident_severity", "type": ["null", "int"], "default": None},
    ],
})


def get_minio_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
    )


def iter_traffic_records(s3):
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=SOURCE_BUCKET, Prefix="date="):
        for obj in page.get("Contents", []):
            body = s3.get_object(Bucket=SOURCE_BUCKET, Key=obj["Key"])["Body"].read()
            for line in body.decode("utf-8").splitlines():
                if line.strip():
                    record = json.loads(line)
                    # json.loads accepts the non-standard "NaN" token as float('nan'),
                    # and some files apparently serialized this field as a float (e.g.
                    # 3.0) rather than an int -- the Avro union ["null","int"] rejects
                    # both NaN and plain float, so normalize here regardless of source.
                    sev = record.get("incident_severity")
                    if isinstance(sev, float):
                        record["incident_severity"] = None if sev != sev else int(sev)
                    yield record


def main():
    s3 = get_minio_client()
    schema_registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    avro_serializer = AvroSerializer(schema_registry, TRAFFIC_EVENT_SCHEMA_STR)
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

    sent = 0
    errors = 0

    def on_delivery(err, msg):
        nonlocal errors
        if err is not None:
            errors += 1
            print(f"[produce_traffic_events] delivery failed: {err}")

    for record in iter_traffic_records(s3):
        producer.produce(
            topic=TOPIC,
            key=record["event_id"],
            value=avro_serializer(record, SerializationContext(TOPIC, MessageField.VALUE)),
            on_delivery=on_delivery,
        )
        sent += 1
        if sent % 5000 == 0:
            producer.poll(0)
            print(f"[produce_traffic_events] produced {sent} events so far...")

    producer.flush()
    print(f"[produce_traffic_events] done: {sent} events produced, {errors} delivery errors")


if __name__ == "__main__":
    main()
