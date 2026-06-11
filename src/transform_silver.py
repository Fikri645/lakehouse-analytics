"""Bronze -> Silver: the Spark heavy-lift, writing partitioned Iceberg.

Reads every ``lake/bronze/yellow_*.parquet``, applies the quality contract,
derives analytics columns, and writes a partitioned, ACID Iceberg table
``rest.lakehouse.trips_silver``. Row counts at each stage and the wall-clock
go to ``reports/silver_metrics.json`` (target T1).

Run (inside the spark-iceberg container):
    spark-submit /home/iceberg/src/transform_silver.py
"""
from __future__ import annotations

import glob
import json
import sys
import time
from functools import reduce

sys.path.insert(0, "/home/iceberg")
from src.spark_session import build_spark  # noqa: E402

BRONZE_GLOB = "/home/iceberg/lake/bronze/yellow_*.parquet"
TABLE = "rest.lakehouse.trips_silver"
REPORTS = "/home/iceberg/reports"

# Canonical schema — TLC drifts column physical types across monthly files
# (e.g. VendorID is INT32 in 2023-10 but INT64 elsewhere), so each file is
# read with its own schema then CAST to this contract before union. Floaty,
# nullable columns are read as double to absorb both int and float variants.
CANON = {
    "VendorID": "bigint", "tpep_pickup_datetime": "timestamp",
    "tpep_dropoff_datetime": "timestamp", "passenger_count": "double",
    "trip_distance": "double", "RatecodeID": "double",
    "PULocationID": "bigint", "DOLocationID": "bigint",
    "payment_type": "bigint", "fare_amount": "double",
    "tip_amount": "double", "tolls_amount": "double",
    "total_amount": "double", "congestion_surcharge": "double",
    "airport_fee": "double",
}


def read_bronze_unified(spark):
    """Read every monthly file with its own schema, cast to CANON, union."""
    from pyspark.sql import functions as F

    frames = []
    for path in sorted(glob.glob(BRONZE_GLOB)):
        df = spark.read.parquet(path)
        cols = [F.col(c).cast(t).alias(c) for c, t in CANON.items()
                if c in df.columns]
        frames.append(df.select(*cols))
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True),
                  frames)


# Quality contract — documented, testable rules. A row must satisfy ALL.
QUALITY_SQL = """
    fare_amount >= 0
    AND total_amount > 0
    AND trip_distance > 0 AND trip_distance < 200
    AND passenger_count >= 1
    AND tpep_pickup_datetime < tpep_dropoff_datetime
    AND year(tpep_pickup_datetime) = 2023
"""


def main() -> None:
    from pyspark.sql import functions as F

    spark = build_spark("bronze_to_silver")
    t0 = time.perf_counter()

    raw = read_bronze_unified(spark)
    n_raw = raw.count()

    # 1) dedup exact duplicates, 2) quality filter
    clean = raw.dropDuplicates().where(QUALITY_SQL)
    n_clean = clean.count()

    # 3) derive analytics columns
    silver = (
        clean
        .withColumn("trip_duration_min",
                    (F.col("tpep_dropoff_datetime").cast("long")
                     - F.col("tpep_pickup_datetime").cast("long")) / 60.0)
        .withColumn("fare_per_mile",
                    F.round(F.col("fare_amount") / F.col("trip_distance"), 2))
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
        .withColumn("pickup_dow", F.dayofweek("tpep_pickup_datetime"))
        .withColumn("pickup_month", F.date_format("tpep_pickup_datetime",
                                                  "yyyy-MM"))
        .withColumn("is_weekend",
                    F.dayofweek("tpep_pickup_datetime").isin(1, 7))
        .where("trip_duration_min > 0 AND trip_duration_min < 1440")
    )

    # 4) write partitioned Iceberg (partition by pickup month)
    (silver.writeTo(TABLE)
           .partitionedBy("pickup_month")
           .tableProperty("format-version", "2")
           .createOrReplace())

    n_silver = spark.table(TABLE).count()
    elapsed = time.perf_counter() - t0

    metrics = {
        "rows_raw": n_raw,
        "rows_after_dedup_quality": n_clean,
        "rows_silver_written": n_silver,
        "rows_dropped": n_raw - n_clean,
        "drop_pct": round(100 * (n_raw - n_clean) / n_raw, 2),
        "wall_seconds": round(elapsed, 1),
        "rows_per_sec": int(n_raw / elapsed),
        "partitions": spark.sql(
            f"SELECT count(*) FROM {TABLE}.partitions").collect()[0][0],
    }
    import os
    os.makedirs(REPORTS, exist_ok=True)
    with open(f"{REPORTS}/silver_metrics.json", "w") as f:
        json.dump(metrics, f, indent=1)
    print("SILVER_METRICS " + json.dumps(metrics))
    spark.stop()


if __name__ == "__main__":
    main()
