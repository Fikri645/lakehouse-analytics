"""Export the Iceberg Silver table to local partitioned Parquet for the dbt
gold layer (dbt-duckdb reads local Parquet — no S3 round-trip needed for the
marts). The Iceberg table stays the system of record; this is a serving copy.

Run (inside the container):
    spark-submit /home/iceberg/src/export_silver.py
"""
from __future__ import annotations

import sys

sys.path.insert(0, "/home/iceberg")
from src.spark_session import build_spark  # noqa: E402

TABLE = "rest.lakehouse.trips_silver"
OUT = "/home/iceberg/lake/silver"


def main() -> None:
    spark = build_spark("export_silver")
    df = spark.table(TABLE)
    (df.write.mode("overwrite").partitionBy("pickup_month")
       .parquet(OUT))
    print(f"EXPORT_OK rows={df.count()} -> {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()
