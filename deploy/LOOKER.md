# BI dashboard — Looker Studio on the BigQuery marts (free)

The gold marts live in BigQuery `streaming-fraud.lakehouse`. Looker Studio
reports are built in the UI (no create API), but the **Linking API** opens a
new report pre-connected to a mart — one click, then arrange + share.

## One-click connect (per mart)

Open these URLs (signed into the same Google account), each instantiates a
fresh data source on the mart:

- **Daily revenue trend**
  https://lookerstudio.google.com/reporting/create?ds.connector=bigQuery&ds.projectId=streaming-fraud&ds.datasetId=lakehouse&ds.tableId=mart_daily_revenue
- **Zone demand**
  https://lookerstudio.google.com/reporting/create?ds.connector=bigQuery&ds.projectId=streaming-fraud&ds.datasetId=lakehouse&ds.tableId=mart_zone_demand
- **Payment mix**
  https://lookerstudio.google.com/reporting/create?ds.connector=bigQuery&ds.projectId=streaming-fraud&ds.datasetId=lakehouse&ds.tableId=mart_payment_mix
- **Hour × day-of-week heatmap**
  https://lookerstudio.google.com/reporting/create?ds.connector=bigQuery&ds.projectId=streaming-fraud&ds.datasetId=lakehouse&ds.tableId=mart_hourly_demand

## Build + share (≈10 min)

1. Open the first URL → **Add to report**.
2. Add charts: **time series** (date_day × total_revenue), **bar** for
   revenue_per_trip; from the other sources add a **table** (top zones),
   **pie** (payment mix), and a **pivot/heatmap** (pickup_hour × pickup_dow,
   metric n_trips).
3. **Share → Manage access → Anyone with the link → Viewer** → copy the URL.
4. Put that URL in the README, portfolio card, and wiki source page.

## Alternative: self-hosted Metabase

`docker compose --profile bi up metabase` starts Metabase on :3000; add a
BigQuery (service-account) or DuckDB connection and build dashboards there —
the in-repo, runnable BI artifact.
