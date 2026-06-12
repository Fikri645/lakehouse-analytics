select pickup_month, payment_type, n_trips, total_revenue
from read_parquet('../lake/gold/agg_payment/*.parquet')
