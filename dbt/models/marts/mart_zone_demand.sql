-- top pickup zones by trips + revenue (joined to names) for the BI map
select
    z.borough, z.zone,
    sum(f.n_trips)        as n_trips,
    round(sum(f.total_revenue), 2) as total_revenue
from {{ ref('stg_fct_daily_zone') }} f
left join {{ ref('dim_zone') }} z on f.pulocationid = z.location_id
group by 1, 2
order by n_trips desc
