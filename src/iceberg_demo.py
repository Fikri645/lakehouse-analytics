"""T3 — Iceberg superpowers a plain Parquet lake cannot do: snapshot
time-travel and in-place schema evolution.

Runs against ``rest.lakehouse.trips_silver`` after the silver build.

Run (inside the container):
    spark-submit /home/iceberg/src/iceberg_demo.py
"""
from __future__ import annotations

import json
import sys

sys.path.insert(0, "/home/iceberg")
from src.spark_session import build_spark  # noqa: E402

TABLE = "rest.lakehouse.trips_silver"


def main() -> None:
    spark = build_spark("iceberg_demo")
    out: dict = {}

    # --- snapshots / time-travel ---
    snaps = spark.sql(
        f"SELECT snapshot_id, committed_at, operation "
        f"FROM {TABLE}.snapshots ORDER BY committed_at").collect()
    out["n_snapshots"] = len(snaps)
    current_rows = spark.table(TABLE).count()
    out["current_rows"] = current_rows

    if snaps:
        first_id = snaps[0]["snapshot_id"]
        # query the table AS OF its first snapshot — data as it was then
        old = spark.read.option("snapshot-id", first_id).table(TABLE)
        out["first_snapshot_id"] = int(first_id)
        out["rows_at_first_snapshot"] = old.count()
        out["time_travel_works"] = True

    # --- schema evolution: add a column without rewriting data files ---
    # (Iceberg SQL has no ADD COLUMN IF NOT EXISTS, so guard manually for
    # idempotent reruns.)
    existing = [f.name for f in spark.table(TABLE).schema.fields]
    if "tip_pct" not in existing:
        spark.sql(f"ALTER TABLE {TABLE} ADD COLUMN "
                  "tip_pct double COMMENT 'tip as % of fare'")
    cols = [f.name for f in spark.table(TABLE).schema.fields]
    out["schema_evolution_added_tip_pct"] = "tip_pct" in cols
    out["n_columns_after_evolution"] = len(cols)

    print("ICEBERG_DEMO " + json.dumps(out))
    with open("/home/iceberg/reports/iceberg_demo.json", "w") as f:
        json.dump(out, f, indent=1)
    spark.stop()


if __name__ == "__main__":
    main()
