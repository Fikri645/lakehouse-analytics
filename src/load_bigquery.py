"""Load the dbt gold marts from the local DuckDB warehouse into BigQuery.

Only the small, aggregated marts land in BigQuery (hundreds of rows each) —
the 35M-row Silver stays in the lakehouse, so this stays inside BigQuery's
free tier. Auth via Application Default Credentials (`gcloud auth
application-default login`).

Run:  python -m src.load_bigquery
"""
from __future__ import annotations

import duckdb
from google.cloud import bigquery

from src import config

DUCKDB = str(config.ROOT / "lake" / "warehouse.duckdb")
MARTS = [
    "mart_daily_revenue",
    "mart_zone_demand",
    "mart_payment_mix",
    "dim_zone",
    "mart_hourly_demand",
]


def main() -> None:
    client = bigquery.Client(project=config.BQ_PROJECT)
    ds_id = f"{config.BQ_PROJECT}.{config.BQ_DATASET}"
    ds = bigquery.Dataset(ds_id)
    ds.location = "US"
    client.create_dataset(ds, exists_ok=True)
    print(f"[bq] dataset ready: {ds_id}")

    con = duckdb.connect(DUCKDB, read_only=True)
    for mart in MARTS:
        df = con.sql(f"SELECT * FROM main.{mart}").df()
        table_id = f"{ds_id}.{mart}"
        job = client.load_table_from_dataframe(
            df, table_id,
            job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE"))
        job.result()
        n = client.get_table(table_id).num_rows
        print(f"[bq] {mart:<22s} -> {table_id}  ({n:,} rows)")
    con.close()
    print("[bq] done — marts live in BigQuery")


if __name__ == "__main__":
    main()
