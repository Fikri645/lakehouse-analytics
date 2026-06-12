-- hour x day-of-week demand heatmap source
select pickup_hour, pickup_dow, n_trips, avg_fare
from {{ ref('stg_agg_hourly') }}
order by pickup_dow, pickup_hour
