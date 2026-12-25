"""Iceberg through Lakekeeper: first-run setup and the two tables."""

import json
import urllib.error
import urllib.request

import pyarrow as pa
from pyarrow.fs import S3FileSystem
from pyiceberg.catalog import load_catalog

from app import config

SCHEMAS = {
    "customers": pa.schema([(n, pa.string()) for n in ("id", "full_name", "email", "phone")]),
    "tickets": pa.schema([("id", pa.int64()), ("customer_id", pa.string()),
                          ("subject", pa.string()), ("body", pa.string())]),
}


def _post(path, body, ok_codes):
    req = urllib.request.Request(config.LAKEKEEPER + path, json.dumps(body).encode(),
                                 {"Content-Type": "application/json"})
    try:
        urllib.request.urlopen(req, timeout=30).close()
    except urllib.error.HTTPError as e:
        text = e.read().decode(errors="replace")
        if not any(code in text for code in ok_codes):
            raise RuntimeError(f"{path} failed: {e.code} {text}") from None


def setup():
    """Create the bucket, bootstrap Lakekeeper and add the warehouse. Safe to rerun."""
    S3FileSystem(endpoint_override=config.S3_ENDPOINT, access_key=config.S3_KEY, secret_key=config.S3_SECRET,
                 region="local", allow_bucket_creation=True).create_dir(config.WAREHOUSE)
    _post("/management/v1/bootstrap", {"accept-terms-of-use": True},
          ["CatalogAlreadyBootstrapped"])
    _post("/management/v1/warehouse", {
        "warehouse-name": config.WAREHOUSE,
        "storage-profile": {"type": "s3", "bucket": config.WAREHOUSE, "endpoint": config.S3_ENDPOINT,
                            "region": "local", "path-style-access": True, "flavor": "s3-compat",
                            "sts-enabled": False, "remote-signing-enabled": False},
        "storage-credential": {"type": "s3", "credential-type": "access-key",
                               "access-key-id": config.S3_KEY, "secret-access-key": config.S3_SECRET},
    }, ["CreateWarehouseNameAlreadyExists", "StorageProfileOverlap", "WarehouseAlreadyExists"])


def catalog():
    return load_catalog("lake", **{
        "uri": config.LAKEKEEPER + "/catalog", "warehouse": config.WAREHOUSE,
        "s3.endpoint": config.S3_ENDPOINT, "s3.access-key-id": config.S3_KEY,
        "s3.secret-access-key": config.S3_SECRET, "s3.region": "local",
    })


def all_tables():
    cat = catalog()
    return [cat.load_table(name) for name in cat.list_tables(config.NAMESPACE)]


def tables():
    """Return {name: Iceberg table}, creating what is missing."""
    cat = catalog()
    cat.create_namespace_if_not_exists(config.NAMESPACE)
    return {name: cat.create_table_if_not_exists(f"{config.NAMESPACE}.{name}", schema)
            for name, schema in SCHEMAS.items()}
