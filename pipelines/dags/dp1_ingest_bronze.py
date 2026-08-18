"""DP1: ingest source data (MinIO) into the Bronze zone.

1. preflight_check    # source parquet tồn tại; bucket warehouse + namespace bronze sẵn sàng
2. Ingest: đọc watermark → filter created_ts > watermark → ghi OVERWRITE partition ingest_date={{ds}}
3. validate_bronze    # row count > 0, schema; đo dup/missing rates (ghi nhận)
4. update_watermarks  # CHỈ chạy khi validate pass → set Airflow Variables

Bronze lưu qua Iceberg REST catalog (namespace "bronze", warehouse bucket "warehouse"),
không còn ghi Delta path-based. Xem common/iceberg_utils.py cho phần kết nối catalog.
"""
import pendulum
from airflow.decorators import dag, task

SOURCE_BUCKET = "src-logistics-offline"
TABLES = ['shipments','carriers','routes','weather_events']
CONN_ID = "minio_source"
TABLE_COLS = {
    "shipments": ["shipment_id", "pickup_ts", "origin_region", "dest_region", "service_tier", "carrier_id", "route_id", "weight_kg", "volume_cm3", "declared_value", "is_business", "created_ts"],
    "carriers": ["carrier_id", "carrier_name", "reliability_score", "max_daily_capacity", "tier_coverage", "n_active_routes", "base_cost", "surcharge_rate", "payment_terms"],
    "routes": ["route_id", "origin_region", "dest_region", "distance_km", "n_depot_hops", "n_major_cities_on_route", "historical_delay_rate", "avg_transit_days"],
    "weather_events": ["weather_event_id", "region", "event_type", "severity", "start_date", "end_date"],
}

@dag(
    schedule = "@daily",
    start_date = pendulum.datetime(2026, 7, 1, tz="UTC"),
    catchup = False, #chọn false vì đây là dữ liệu tĩnh, không cần quan tâm quá khứ
    tags = ["dp1", "bronze"],
)

def dp1_ingest_bronze():
    # 1. preflight_check
    @task
    def preflight_check() -> list[str]:
        """Kiểm tra 4 parquet nguồn tồn tại; đảm bảo bucket warehouse + namespace bronze."""
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from common.iceberg_utils import get_catalog, ensure_namespace

        hook = S3Hook(aws_conn_id = CONN_ID)
        found = []
        for t in TABLES:
            if hook.check_for_key(f'{t}.parquet', bucket_name = SOURCE_BUCKET):
                found.append(t)
            else:
                raise ValueError(f"Table {t} not found in source bucket")

        if not hook.check_for_bucket("warehouse"):
            hook.create_bucket(bucket_name = "warehouse")

        ensure_namespace(get_catalog(), "bronze")
        return found

    def _write_bronze(catalog, table: str, df, ds: str):
        """Ghi df vào bronze.raw_{table}: tạo bảng nếu chưa có (partition identity
        trên ingest_date), rồi overwrite đúng partition ingest_date=ds. Dùng chung
        cho cả ingest_shipments (incremental) và ingest_snapshot (full snapshot)
        vì cả hai chỉ khác nhau ở cách CHUẨN BỊ df, còn cách GHI thì giống hệt."""
        import pyarrow as pa
        from pyiceberg.transforms import IdentityTransform
        from pyiceberg.expressions import EqualTo

        identifier = f"bronze.raw_{table}"
        arrow_tbl = pa.Table.from_pandas(df, preserve_index=False)

        iceberg_table = catalog.create_table_if_not_exists(identifier, schema=arrow_tbl.schema)
        if not iceberg_table.spec().fields:
            with iceberg_table.update_spec() as update:
                update.add_field("ingest_date", IdentityTransform())
            iceberg_table = catalog.load_table(identifier)

        iceberg_table.overwrite(arrow_tbl, overwrite_filter=EqualTo("ingest_date", ds))

    @task
    def ingest_shipments(ds=None) -> dict:
        """Incremental ingest shipments -> bronze, overwrite partition ingest_date={ds}."""
        import pandas as pd
        from airflow.models import Variable
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from io import BytesIO
        from common.iceberg_utils import get_catalog

        # 1. đọc watermark từ Variable
        watermark = Variable.get("dp1_shipments_watermark", default_var = "1970-01-01T00:00:00")

        # 2. đọc parquet từ MinIO
        hook = S3Hook(aws_conn_id = CONN_ID)
        obj = hook.get_key("shipments.parquet", bucket_name = SOURCE_BUCKET)
        df = pd.read_parquet(BytesIO(obj.get()["Body"].read()))

        # 3. incremental filter
        for col in df.select_dtypes(include=["datetime64[ns]"]).columns:
            df[col] = df[col].dt.floor("us").astype("datetime64[us]")
        df = df[df["created_ts"] > pd.Timestamp(watermark)].reset_index(drop = True) #thêm reset index

        if df.empty:
            print("No new rows since watermark - skipping write")
            return {"rows": 0, "max_created_ts": None}

        # 4. gắn cột partition
        df["ingest_date"] = ds

        # 5. ghi Iceberg, OVERWRITE đúng partition này
        _write_bronze(get_catalog(), "shipments", df, ds)

        # 6. return metrics
        return {
            "rows": len(df),
            "max_created_ts": str(df.created_ts.max()) if len(df) else None,
        }

    @task
    def ingest_snapshot(table: str, ds=None) -> dict:
        """Full-snapshot ingest cho bảng dimension nhỏ (không watermark)."""
        # đọc {table}.parquet -> chuẩn hóa timestamp (nếu có) -> ingest_date=ds
        import pandas as pd
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from io import BytesIO
        from common.iceberg_utils import get_catalog

        hook = S3Hook(aws_conn_id = CONN_ID)
        obj = hook.get_key(f"{table}.parquet", bucket_name = SOURCE_BUCKET)
        df = pd.read_parquet(BytesIO(obj.get()["Body"].read()))

        for col in df.select_dtypes(include=["datetime64[ns]"]).columns:
            df[col] = df[col].dt.floor("us").astype("datetime64[us]")
        df["ingest_date"] = ds

        _write_bronze(get_catalog(), table, df, ds)
        return {"table": table, "rows": len(df)}

    @task
    def validate_bronze():
        from common.iceberg_utils import get_catalog

        catalog = get_catalog()
        problems = []
        summary = {}
        for t in TABLES:
            df_t = catalog.load_table(f"bronze.raw_{t}").scan().to_pandas()
            if len(df_t) == 0:
                problems.append(f"raw_{t}: 0 rows")
            missing_cols = [c for c in TABLE_COLS[t] if c not in df_t.columns]
            if missing_cols:
                problems.append(f"raw_{t}: missing columns {missing_cols}")
            summary[t] = len(df_t)
            if t == "shipments":
                dup_rate = df_t["shipment_id"].duplicated().mean()
                miss_rate = df_t["weight_kg"].isna().mean()
                print(f"[metrics] dup_rate={dup_rate:.2%} (baseline ~1.5%), "
                      f"missing_weight={miss_rate:.2%} (baseline ~1.5-6%)")
                summary["dup_rate"] = round(dup_rate, 4)
                summary["missing_weight"] = round(miss_rate, 4)
        if problems:
            raise ValueError(f"Bronze validation failed: {problems}")
        return summary

    @task
    def update_watermarks(ship_metrics: dict):
        from airflow.models import Variable
        if ship_metrics["max_created_ts"]:
            Variable.set("dp1_shipments_watermark", ship_metrics["max_created_ts"])

    @task
    def emit_lineage():
        """Re-register lineage/schema/contract metadata in DataHub after every
        successful Bronze run -- see common/datahub_utils.py. Registers all 14
        tables (not just Bronze), same idempotent full re-emit either way.
        DataHub is an optional/independent stack that often isn't up (e.g. after
        a Docker Desktop restart) -- warn instead of failing DP1, which already
        succeeded above this task."""
        from common.datahub_utils import run_emit_lineage
        try:
            run_emit_lineage()
        except Exception as e:
            print(f"[emit_lineage] WARNING: DataHub lineage refresh failed, "
                  f"DP1 output is unaffected: {e}")

    pre = preflight_check()
    ships = ingest_shipments()
    snapshots = [
        ingest_snapshot.override(task_id=f"ingest_{t}")(t)
        for t in ["carriers", "routes", "weather_events"]
    ]
    val = validate_bronze()
    upd = update_watermarks(ships)

    pre >> [ships]+snapshots >> val >> upd >> emit_lineage()
dp1_ingest_bronze()
