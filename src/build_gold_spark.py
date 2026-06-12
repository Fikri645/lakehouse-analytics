"""Gold aggregation in Spark — collapse 35M Silver rows into small marts.

Aggregating the full Silver (a genuine Spark job over all 35M rows) yields
KB–MB marts, which dbt then dimensionally models + tests and which load into
BigQuery's free tier. This avoids materialising 35M rows to Parquet (which
OOM'd the local driver) while keeping every row in the computation.

Writes to ``lake/gold/<mart>/`` as single-file Parquet (coalesce(1)):
  * fct_daily_zone   — date × pickup-zone grain (the fact, ~100k rows)
  * agg_daily        — daily revenue/volume trend
  * agg_hourly       — hour × day-of-week demand
  * agg_payment      — month × payment-type mix

Run (inside the container):
    spark-submit /home/iceberg/src/build_gold_spark.py
"""
from __future__ import annotations

import sys

sys.path.insert(0, "/home/iceberg")
from src.spark_session import build_spark  # noqa: E402

SILVER = "rest.lakehouse.trips_silver"
OUT = "/home/iceberg/lake/gold"


def main() -> None:
    from pyspark.sql import functions as F

    spark = build_spark("build_gold")
    s = spark.table(SILVER)

    def write(df, name):
        df.coalesce(1).write.mode("overwrite").parquet(f"{OUT}/{name}")

    # fact: daily × pickup zone
    fct = (s.groupBy("pickup_date", "PULocationID")
            .agg(F.count("*").alias("n_trips"),
                 F.round(F.sum("total_amount"), 2).alias("total_revenue"),
                 F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
                 F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
                 F.round(F.avg("trip_duration_min"), 2)
                  .alias("avg_duration_min"),
                 F.round(F.avg(
                     F.when(F.col("fare_amount") > 0,
                            100 * F.col("tip_amount") / F.col("fare_amount"))
                 ), 2).alias("avg_tip_pct")))
    write(fct, "fct_daily_zone")

    write(s.groupBy("pickup_date")
           .agg(F.count("*").alias("n_trips"),
                F.round(F.sum("total_amount"), 2).alias("total_revenue"),
                F.round(F.avg("fare_amount"), 2).alias("avg_fare")),
          "agg_daily")

    write(s.groupBy("pickup_hour", "pickup_dow")
           .agg(F.count("*").alias("n_trips"),
                F.round(F.avg("fare_amount"), 2).alias("avg_fare")),
          "agg_hourly")

    write(s.groupBy("pickup_month", "payment_type")
           .agg(F.count("*").alias("n_trips"),
                F.round(F.sum("total_amount"), 2).alias("total_revenue")),
          "agg_payment")

    counts = {n: spark.read.parquet(f"{OUT}/{n}").count()
              for n in ("fct_daily_zone", "agg_daily", "agg_hourly",
                        "agg_payment")}
    print("GOLD_OK " + str(counts))
    spark.stop()


if __name__ == "__main__":
    main()
