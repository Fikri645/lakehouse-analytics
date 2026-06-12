select pickup_date, n_trips, total_revenue, avg_fare
from read_parquet('../lake/gold/agg_daily/*.parquet')
