# Project Plan — Cloud Lakehouse + Spark + BI

> Status: **EXECUTING.** Stack rationale in [RESEARCH.md](RESEARCH.md).
> Pitch: *"A medallion-architecture lakehouse on NYC TLC trip data:
> PySpark transforms 40M+ rows into partitioned Apache Iceberg tables, dbt
> builds tested star-schema marts, the gold layer lands in BigQuery, and a
> live Looker Studio dashboard sits on top — orchestrated by Airflow, all
> at Rp 0."* Closes the **Spark + Warehouse + BI** gaps in one project.

## Phases

### Phase 1 — Scaffold + Spark/Iceberg via Docker + ingest (~1 day)
- Repo, venv 3.11, `docker-compose` with `tabulario/spark-iceberg` (Spark 3.5
  + Iceberg runtime + a local REST catalog — sidesteps Windows-native Spark
  pain and the Java-8 risk).
- `src/ingest.py`: download N months of NYC Yellow Taxi Parquet → `lake/bronze/`.
- Smoke: PySpark reads bronze, prints schema + row count. **Java/Iceberg
  compatibility resolved here (the #1 risk).**

### Phase 2 — Bronze→Silver Spark + Iceberg (~1–2 days)
- `src/transform_silver.py` (PySpark): dedup, type-cast, derive
  (trip_duration, fare_per_mile, pickup hour/dow), quality filter (drop
  negative fares / zero-distance), **partition by pickup month**, write
  **Iceberg** `silver.trips`. **T1 scale bench** logged.
- `src/iceberg_demo.py`: **time-travel** (snapshot query) + **schema
  evolution** (add column, no rewrite) → **T3**.

### Phase 3 — Gold marts with dbt + tests (~1 day)
- dbt project (dbt-duckdb over the Iceberg/Parquet): star schema —
  `fct_trips`, `dim_date`, `dim_zone` (TLC zone lookup), `dim_payment`;
  aggregate marts (`agg_daily_revenue`, `agg_zone_demand`, `agg_hourly`).
- dbt tests: not_null / unique / relationships / accepted_values; a seeded
  bad row must fail a test → **T2**. Incremental model → **T4**.

### Phase 4 — BigQuery + Looker Studio (~1 day)
- `src/load_bigquery.py`: load gold marts → BigQuery dataset `lakehouse`
  (free tier; only aggregated MBs).
- Looker Studio dashboard on the BQ marts → **public shareable URL (T5)**.
- Metabase `docker-compose` profile + screenshots as the self-host option.

### Phase 5 — Airflow orchestration + tests + CI (~1 day)
- Airflow DAG: `ingest → spark_silver → dbt_run → dbt_test → load_bq`.
- pytest (transform helpers, schema, quality rules — no Spark needed via
  small fixtures), flake8, GitHub Actions, README with measured T1–T5.

### Phase 6 — Ship
GitHub push + CI green · wiki ingest + gap-analysis (Spark/Warehouse/BI →
closed) · Career Profile + MOC · portfolio card (live Looker Studio URL) ·
GitHub profile README.

## Repo layout
```
lakehouse-analytics/
├── RESEARCH.md · PLAN.md · README.md
├── docker-compose.yml          ← spark-iceberg (+ minio, metabase profiles)
├── src/
│   ├── config.py · ingest.py · transform_silver.py
│   ├── iceberg_demo.py · load_bigquery.py · quality.py
├── dbt/                         ← dbt-duckdb project (models/, tests/, seeds/)
├── airflow/dags/lakehouse_dag.py
├── lake/  (bronze/ silver/ — gitignored)
├── deploy/  · tests/  · .github/workflows/ci.yml · reports/
```

## Definition of Done
- [ ] `docker compose up` → Spark+Iceberg ready; one command ingests + builds silver
- [ ] T1–T5 with numbers in `reports/results.md`
- [ ] dbt tests + pytest + flake8 + CI green
- [ ] BigQuery marts + **live Looker Studio dashboard URL**
- [ ] Wiki + portfolio + GitHub profile updated; 3 Tier-1/2 gaps closed
