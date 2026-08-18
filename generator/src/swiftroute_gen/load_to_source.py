"""Upload generated data to MinIO - the simulated SOURCE SYSTEM boundary.

MinIO plays another department's storage. After this load, downstream
consumers (Section 02 ingestion pipeline DP1) must pull from MinIO, never
from the local data/ folder: the folder is generator-internal.

Buckets (one per source system):
- src-logistics-offline : parquet tables (shipments, carriers, routes, weather)
- src-logistics-traffic : hourly jsonl stream files (traffic/date=…/hour=…)

The generator-internal `_traffic_ground_truth.parquet` is deliberately NOT
uploaded - it does not exist in the real world (see docs/02_data_generator_offline.md).

Credentials come from env vars (MINIO_ROOT_USER / MINIO_ROOT_PASSWORD),
defaulting to the local-dev values in docker-compose.yml.
"""

import os
from pathlib import Path

from minio import Minio

from swiftroute_gen.utils import DATA_DIR

OFFLINE_BUCKET = "src-logistics-offline"
TRAFFIC_BUCKET = "src-logistics-traffic"


def get_client() -> Minio:
    return Minio(
        os.environ.get("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.environ.get("MINIO_ROOT_USER", "minioadmin"),
        secret_key=os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
        secure=False,  # local dev only
    )


def ensure_bucket(client: Minio, bucket: str) -> None:
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)


def upload_tree(client: Minio, bucket: str, root: Path, pattern: str,
                exclude_prefix: str = "_") -> int:
    """Upload every file under root matching pattern, keyed by relative path."""
    n = 0
    for path in sorted(root.rglob(pattern)):
        if path.name.startswith(exclude_prefix):
            continue  # generator-internal files stay local
        key = path.relative_to(root).as_posix()
        client.fput_object(bucket, key, str(path))
        n += 1
    return n


def main() -> None:
    client = get_client()
    ensure_bucket(client, OFFLINE_BUCKET)
    ensure_bucket(client, TRAFFIC_BUCKET)

    n_off = upload_tree(client, OFFLINE_BUCKET, DATA_DIR / "offline", "*.parquet")
    print(f"{OFFLINE_BUCKET}: uploaded {n_off} parquet tables")

    n_str = upload_tree(client, TRAFFIC_BUCKET, DATA_DIR / "streaming" / "traffic", "*.jsonl")
    print(f"{TRAFFIC_BUCKET}: uploaded {n_str:,} hourly stream files")

    # verify: list what a downstream consumer would see
    print("\nSource-system view (first objects per bucket):")
    for bucket in (OFFLINE_BUCKET, TRAFFIC_BUCKET):
        objs = [o.object_name for _, o in zip(range(5), client.list_objects(bucket, recursive=True))]
        print(f"  {bucket}: {objs}")


if __name__ == "__main__":
    main()
