select p.payment_name, m.pickup_month,
       m.n_trips, m.total_revenue
from {{ ref('stg_agg_payment') }} m
left join {{ ref('dim_payment') }} p on m.payment_type = p.payment_type
order by m.pickup_month, m.n_trips desc
