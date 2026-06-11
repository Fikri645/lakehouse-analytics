# Cloud Lakehouse + Spark + BI — 2026 Stack Research

> Compiled 2026-06-11. Driven by [[Portfolio Gap Analysis - Job Market 2026]]:
> **Spark / big data**, **data warehouse**, and **BI** are the remaining
> Tier-1/2 gaps after streaming + cloud were closed. The Indonesian Data
> Engineer market is the *largest* segment scanned (LinkedIn 487 DE results)
> and its JDs name exactly these: Spark/Hadoop/Hive (Kopi Janji Jiwa),
> ETL→warehouse→BI (SPE, the DE bulk), Tableau/Looker. Budget: **free**.

---

## 1. The Core Tension — and the decision

2026 thought-leadership says *"you don't need Spark anymore — DuckDB + Iceberg
+ dbt runs a lakehouse on a laptop"*
([MotherDuck](https://motherduck.com/learn/top-bigquery-alternatives/),
[DuckDB+Iceberg+dbt](https://medium.com/@mohamedaasir1992/dbt-apache-iceberg-duckdb-for-teams-under-50-dcfb6e1a8ea7)).
**But the job postings literally say "Apache Spark".** So the build uses
**real PySpark** for the heavy transform layer (the résumé keyword + genuine
skill) *and* DuckDB for fast local exploration — showing awareness of both the
incumbent and the 2026 shift. That contrast is itself an interview talking
point.

## 2. Stack Decisions

| Layer | Choice | Why (2026) |
|:--|:--|:--|
| **Table format** | **Apache Iceberg** | The 2026 winner — engine-agnostic, REST-catalog standard; Spark writes, DuckDB/Trino read one copy. Iceberg v3 (deletion vectors, row lineage) closed Delta's feature gap ([Dremio](https://www.dremio.com/blog/apache-iceberg-vs-delta-lake/), [Databricks](https://www.databricks.com/blog/next-era-open-lakehouse-apache-icebergtm-v3-public-preview-databricks)). |
| **Heavy transform** | **PySpark 3.5 + Iceberg runtime** | The named JD skill. Genuine distributed-style transforms (dedup, partitioning, window functions) on a dataset big enough to matter (~40M+ rows). |
| **Modeling / marts** | **dbt** (dbt-duckdb) | Versioned, tested SQL transforms; the DE-market standard, already in Fikri's toolbox. DuckDB reads Iceberg/Parquet natively (DuckDB 1.4 LTS, Sep 2025). |
| **Warehouse** | **Google BigQuery** | Free tier: 1 TB query/month + 10 GB storage, renews monthly. The most-named warehouse + the GCP brand Fikri now has (Cloud Run account). |
| **BI** | **Looker Studio** (live) + **Metabase** (self-host, repo) | Looker Studio: free, native BigQuery, gives a **public shareable dashboard URL** (portfolio artifact). Metabase: self-hosted via Docker in-repo = the "I can run BI infra" signal ([Superset vs Metabase 2026](https://blog.elest.io/apache-superset-vs-metabase-vs-redash-which-open-source-bi-tool-to-self-host-in-2026/)). |
| **Orchestration** | **Apache Airflow** | One DAG: ingest → Spark → dbt → load-to-BigQuery. Reinforces a skill Fikri already shipped (ml-batch-pipeline). |
| **Object storage** | local dir / **MinIO** (S3 API) | The "lake" under the lakehouse; MinIO mirrors S3 for realism, free. |

**Out of scope (documented):** Hadoop/Hive (legacy — Iceberg+Spark is the
modern replacement); Dataproc/EMR (paid — Spark runs locally); Snowflake (no
always-free tier); Databricks (Community Edition retired). Spark is the
keyword; the *managed* big-data services cost money, so they're named, not
used.

## 3. Dataset — NYC TLC Trip Records

[NYC Taxi & Limousine Commission trip data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
— monthly Parquet, public, no auth, ~3M rows/month. A full year of Yellow Taxi
= **~40M rows** — genuinely large enough that Spark earns its place, small
enough to stay in BigQuery's free tier after aggregation. Rich BI dimensions:
revenue trends, demand by hour/day, payment mix, tipping behaviour, zone
heatmaps, fare-per-mile. The canonical DE-at-scale dataset — reviewers grok it
instantly. (Alt considered: Instacart 32M rows — retail KPIs; rejected for
auth friction.)

## 4. Medallion Architecture

```
NYC TLC monthly Parquet  ──ingest──►  Bronze (raw, local lake / MinIO)
        │  PySpark: dedup, type-cast, partition by month, quality filter
        ▼
   Silver  (Apache Iceberg tables, partitioned, ACID, time-travel)
        │  dbt (dbt-duckdb): star schema + aggregations + tests
        ▼
   Gold  (fact_trips + dim_date / dim_zone / dim_payment marts)
        │  load aggregated marts
        ▼
   BigQuery (free tier)  ──►  Looker Studio dashboard (live URL) + Metabase
        ▲
   Apache Airflow DAG orchestrates ingest → spark → dbt → load
```

## 5. Pre-Registered Targets

- **T1 — Spark scale:** transform a full year (~40M rows) Bronze→Silver Iceberg
  on the laptop in a documented wall-time; output partitioned + compacted.
- **T2 — Data quality gates:** dbt tests (not_null, unique, relationships,
  accepted_values) all pass; a deliberately seeded bad row is *caught*.
- **T3 — Iceberg superpowers:** demonstrate **time-travel** (query an older
  snapshot) and **schema evolution** (add a column without rewrite).
- **T4 — Incremental idempotence:** re-running one month reprocesses only that
  partition; row counts stable (no double-load).
- **T5 — Cloud BI live:** Gold marts in BigQuery; Looker Studio dashboard
  public + shareable.

## 6. Risks

| Risk | Mitigation |
|:--|:--|
| **Java 8** on box; Iceberg+Spark 3.5 prefer Java 11/17 | pin Spark 3.5.x (supports Java 8); if Iceberg runtime errors, install Temurin 17 (first-class risk, check Phase 1) |
| PySpark on Windows (winutils, Hadoop native) | run Spark via Docker (`apache/spark`/`tabulario/spark-iceberg`) to dodge Windows-native pain |
| BigQuery free-tier overrun | only **aggregated Gold marts** land in BQ (MBs, not the 40M raw rows); querying stays under 1 TB/month |
| Scope sprawl (Spark+Iceberg+dbt+BQ+BI+Airflow) | strict phasing; each phase independently demoable; Airflow + Metabase are "nice-to-have" tiers |

## 7. Sources

- [2026 Lakehouse guide](https://datalakehousehub.com/blog/2025-09-2026-guide-to-data-lakehouses/) · [Iceberg vs Delta (Dremio)](https://www.dremio.com/blog/apache-iceberg-vs-delta-lake/) · [Iceberg v3 (Databricks)](https://www.databricks.com/blog/next-era-open-lakehouse-apache-icebergtm-v3-public-preview-databricks)
- [DuckDB + Iceberg + dbt](https://www.7tech.co.in/from-spreadsheet-chaos-to-a-laptop-lakehouse-duckdb-iceberg-dbt-reproducible-analytics/) · [dbt-duckdb adapter](https://github.com/duckdb/dbt-duckdb) · [DuckDB lakehouse formats](https://duckdb.org/docs/current/lakehouse_formats)
- [BigQuery vs warehouses 2026](https://clickhouse.com/resources/engineering/top-5-cloud-data-warehouses) · [BigQuery alternatives](https://motherduck.com/learn/top-bigquery-alternatives/)
- [Superset vs Metabase vs Redash 2026](https://blog.elest.io/apache-superset-vs-metabase-vs-redash-which-open-source-bi-tool-to-self-host-in-2026/) · [open-source BI 2026](https://valiotti.com/open-source-business-intelligence-tools/)
