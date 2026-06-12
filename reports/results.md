# Results — NYC TLC Lakehouse (measured 2026-06-12, local)

Medallion pipeline on a full year of NYC Yellow Taxi data, all on one laptop
via Docker (Spark 3.5 + Iceberg + MinIO) + dbt-duckdb.

## Scale
- **Bronze:** 38,310,226 raw rows (12 monthly Parquet files, 607 MB).
- **Silver:** 35,612,058 rows (Iceberg, partitioned by pickup month).
- **Gold:** fct_daily_zone 76,760 · agg_daily 365 · agg_hourly 168 · agg_payment 48.

## T1 — Spark scale (Bronze → Silver Iceberg)
Full year **38.3M → 35.6M** rows (7.04% dropped by the quality contract:
negative fares, zero distance, bad timestamps, out-of-year rows) in
**163 s** on the laptop = **234,445 rows/sec**; written as a 12-partition
Iceberg table. ✅

## T2 — Data-quality gates (dbt)
**29/29 dbt checks pass** — not_null, unique, **referential integrity**
(every `fct_trips_daily.pulocationid` exists in `dim_zone`), accepted_values
on payment names, and a singular `assert_no_negative_revenue` gate. Proven to
*catch* failures: an injected negative-revenue row made the gate fail
("Got 1 result, configured to fail if != 0") before a full-refresh restored
the clean fact. ✅

## T3 — Iceberg superpowers
Snapshot **time-travel** (queried the table AS OF its first snapshot,
35,612,058 rows) and **schema evolution** (`ALTER TABLE ADD COLUMN tip_pct`
with no data rewrite → 23 columns). Things a plain Parquet lake cannot do. ✅

## T4 — Incremental idempotence (dbt)
`fct_trips_daily` is an incremental model. A second `dbt run` kept the row
count at **76,760 → 76,760** (the `where pickup_date > max` guard prevents
double-loading). ✅

## T5 — Cloud warehouse + BI
_Phase 4: gold marts → BigQuery free tier → live Looker Studio dashboard._

## War stories (the real-world friction)
1. **`sleep infinity` override** killed the spark image (its entrypoint
   already keeps it alive).
2. **Git Bash path mangling** (`/home/...` → `C:/Program Files/Git/home/...`)
   — run container commands via PowerShell.
3. **`mc config host add` removed** in the new minio/mc image → `mc alias set`
   (the bucket was silently never created).
4. **MinIO path-style S3** needed on *both* the Spark client and the REST
   catalog (`CATALOG_S3_PATH__STYLE__ACCESS`), else metadata writes die with
   `UnknownHostException`.
5. **Schema drift across monthly Parquet** — `VendorID` is INT32 in 2023-10
   but INT64 elsewhere; a naive glob-read throws. Fixed with per-file read +
   cast-to-canonical-schema + `unionByName`.
6. **MinIO on a Windows bind-mount silently loses buckets** (POSIX vs the
   Docker Desktop virtiofs layer) — switched to a Docker **named volume** so
   the Iceberg warehouse survives restarts.
