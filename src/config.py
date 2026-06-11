"""Central configuration for the lakehouse pipeline.

Paths are expressed both host-side (for ingest, which runs on the host) and
container-side (for Spark, which runs inside the spark-iceberg container,
where the project's ./lake is mounted at /home/iceberg/lake).
"""
from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LAKE_DIR = ROOT / "lake"
BRONZE_DIR = LAKE_DIR / "bronze"
REPORTS_DIR = ROOT / "reports"
for _d in (BRONZE_DIR, REPORTS_DIR):
    _d.mkdir(parents=True, exist_ok=True)

# --------------------------------------------------------------------------- #
# NYC TLC source data
# --------------------------------------------------------------------------- #
TLC_BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data"
TLC_ZONE_LOOKUP = (
    "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
)
# Year of Yellow Taxi data — ~40M rows total (≈3M/month).
YEAR = int(os.environ.get("TLC_YEAR", "2023"))
MONTHS = [f"{m:02d}" for m in range(1, 13)]


def tlc_url(year: int, month: str) -> str:
    return f"{TLC_BASE}/yellow_tripdata_{year}-{month}.parquet"


# --------------------------------------------------------------------------- #
# Iceberg / Spark (container-side paths + REST catalog)
# --------------------------------------------------------------------------- #
BRONZE_IN_CONTAINER = "/home/iceberg/lake/bronze"
CATALOG = "rest"                       # the Iceberg REST catalog service
NS = "lakehouse"                       # namespace
SILVER_TABLE = f"{CATALOG}.{NS}.trips_silver"

SPARK_CATALOG_CONF = {
    "spark.sql.catalog.rest": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.rest.type": "rest",
    "spark.sql.catalog.rest.uri": "http://rest:8181",
    "spark.sql.catalog.rest.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.rest.warehouse": "s3://warehouse/",
    "spark.sql.catalog.rest.s3.endpoint": "http://minio:9000",
    # MinIO serves buckets path-style (minio:9000/warehouse), not
    # virtual-host style (warehouse.minio:9000) — without this the Iceberg
    # S3FileIO write fails to "close current writer".
    "spark.sql.catalog.rest.s3.path-style-access": "true",
    "spark.sql.extensions":
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
}

# --------------------------------------------------------------------------- #
# BigQuery (Phase 4)
# --------------------------------------------------------------------------- #
BQ_PROJECT = os.environ.get("BQ_PROJECT", "streaming-fraud")
BQ_DATASET = os.environ.get("BQ_DATASET", "lakehouse")
