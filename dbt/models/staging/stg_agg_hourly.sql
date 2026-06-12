select pickup_hour, pickup_dow, n_trips, avg_fare
from read_parquet('../lake/gold/agg_hourly/*.parquet')
