-- T2 data-quality gate: the gold fact must never carry negative revenue or
-- non-positive trip counts. Returns offending rows; dbt fails if any exist.
select pickup_date, pulocationid, n_trips, total_revenue
from {{ ref('fct_trips_daily') }}
where total_revenue < 0 or n_trips <= 0
