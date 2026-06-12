{{ config(materialized='incremental', unique_key=['pickup_date','pulocationid']) }}
-- published fact: gold fact joined to the zone dimension.
-- incremental: a re-run only appends new dates (T4 idempotence).
select
    f.pickup_date,
    f.pulocationid,
    z.borough,
    z.zone,
    f.n_trips,
    f.total_revenue,
    f.avg_fare,
    f.avg_distance,
    f.avg_duration_min,
    f.avg_tip_pct
from {{ ref('stg_fct_daily_zone') }} f
left join {{ ref('dim_zone') }} z on f.pulocationid = z.location_id
{% if is_incremental() %}
where f.pickup_date > (select max(pickup_date) from {{ this }})
{% endif %}
