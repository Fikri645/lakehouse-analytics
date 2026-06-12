select
    pickup_date,
    PULocationID as pulocationid,
    n_trips,
    total_revenue,
    avg_fare,
    avg_distance,
    avg_duration_min,
    avg_tip_pct
from read_parquet('../lake/gold/fct_daily_zone/*.parquet')
