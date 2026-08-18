"""Helpers dùng chung cho mọi task Iceberg trong dp1 (và các DAG sau này).

Chỉ 2 hàm: get_catalog() (kết nối REST catalog) và ensure_namespace() (tạo
namespace nếu chưa có, idempotent).
"""

ICEBERG_CATALOG_PROPS = {
    "uri": "http://iceberg-rest:8181",
    "s3.endpoint": "http://host.docker.internal:9000",
    "s3.access-key-id": "minioadmin",
    "s3.secret-access-key": "minioadmin",
}


def get_catalog():
    """Trả về pyiceberg Catalog đã kết nối tới REST catalog service."""
    from pyiceberg.catalog import load_catalog

    return load_catalog("rest", **ICEBERG_CATALOG_PROPS)


def ensure_namespace(catalog, name: str = "bronze"):
    """Tạo namespace `name` trên catalog nếu chưa tồn tại (idempotent)."""
    catalog.create_namespace_if_not_exists(name)
