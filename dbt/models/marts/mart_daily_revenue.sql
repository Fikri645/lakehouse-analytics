select pickup_date, n_trips, total_revenue, avg_fare,
       round(total_revenue / nullif(n_trips,0), 2) as revenue_per_trip
from {{ ref('stg_agg_daily') }}
order by pickup_date
