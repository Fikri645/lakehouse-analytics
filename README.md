# nyc-lakehouse-analytics

[![CI](https://github.com/Fikri645/lakehouse-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/Fikri645/lakehouse-analytics/actions/workflows/ci.yml)
[![Python 3.11](https://img.shields.io/badge/python-3.11-blue.svg)](https://www.python.org/)

A **medallion-architecture data lakehouse** on a full year of NYC Yellow Taxi
trips (**38.3M rows**): **PySpark** transforms Bronze → partitioned **Apache
Iceberg** Silver, **dbt** builds a tested star-schema Gold, the marts land in
**BigQuery**, and **Looker Studio** sits on top — orchestrated by **Airflow**,
all on one laptop at **Rp 0**. Built to close the Spark + Warehouse + BI gaps
from a [3-site Indonesian job-market scan](https://github.com/Fikri645/streaming-fraud-detection).

```
NYC TLC monthly Parquet ──ingest──► Bronze (lake/, 38.3M rows)
       │  PySpark: dedup · quality contract · derive · partition
       ▼
   Silver  ── Apache Iceberg (REST catalog + MinIO), 35.6M rows, ACID,
       │       time-travel, schema evolution
       │  PySpark aggregation → small gold marts
       ▼
   Gold  ── dbt-duckdb star schema: dim_zone/date/payment + incremental
       │     fct_trips_daily + BI marts; 29 data tests
       ▼
   BigQuery (free tier) ──► Looker Studio dashboard   ·   Airflow DAG
```

## Measured results ([full report](reports/results.md))

| Target | Result |
|:--|:--|
| **T1** Spark scale | 38.3M → 35.6M rows (7.04% dropped by quality contract) in **163 s = 234k rows/s**; 12-partition Iceberg |
| **T2** data quality | **29/29 dbt checks** (incl. referential integrity + a no-negative-revenue gate); proven to *catch* an injected bad row |
| **T3** Iceberg superpowers | snapshot **time-travel** + **schema evolution** (ADD COLUMN, no rewrite) |
| **T4** incremental idempotence | re-run stable at **76,760 rows** |
| **T5** cloud warehouse + BI | 5 marts **live in BigQuery**; verified: **$1.03B** annual revenue, **JFK** busiest zone (1.89M), **18:00** busiest hour |

## The Spark-vs-2026 question

2026 thought-leadership says *"skip Spark, use DuckDB+Iceberg+dbt"*. The
**job postings still say Apache Spark**, so the heavy Bronze→Silver transform
is genuine **PySpark**, while **DuckDB** powers the gold layer — both the
incumbent skill and the modern shift, on one project (rationale:
[RESEARCH.md](RESEARCH.md)).

## Quick start

```bash
docker compose up -d            # Spark 3.5 + Iceberg REST catalog + MinIO
py -3.11 -m venv .venv && .venv\Scripts\activate
pip install -r requirements.txt

python -m src.ingest            # NYC TLC year -> lake/bronze (~38M rows)
docker compose exec spark-iceberg spark-submit /home/iceberg/src/transform_silver.py
docker compose exec spark-iceberg spark-submit /home/iceberg/src/build_gold_spark.py
cd dbt && dbt build --profiles-dir .     # star schema + 29 tests
python -m src.load_bigquery     # marts -> BigQuery (needs gcloud ADC)
pytest tests/ -v                # DuckDB-validated quality contract
```

## Six bring-up war stories (the real friction)

1. A `sleep infinity` command override killed the Spark image (its entrypoint
   already keeps it alive).
2. Git Bash mangled `/home/...` container paths → run via PowerShell.
3. The new `minio/mc` image replaced `mc config host add` with `mc alias set`
   — the bucket was silently never created.
4. MinIO needs **path-style S3** on *both* the Spark client and the REST
   catalog, else metadata writes die with `UnknownHostException`.
5. **Schema drift** across monthly Parquet — `VendorID` is INT32 in 2023-10,
   INT64 elsewhere → per-file read + cast-to-canonical + `unionByName`.
6. MinIO on a **Windows bind-mount silently loses buckets** → Docker **named
   volume** so the Iceberg warehouse survives restarts.

## License

MIT
