-- date dimension generated from the daily aggregate
select
    pickup_date as date_day,
    year(pickup_date)        as year,
    month(pickup_date)       as month,
    day(pickup_date)         as day,
    dayofweek(pickup_date)   as day_of_week,
    dayname(pickup_date)     as day_name,
    (dayofweek(pickup_date) in (0, 6)) as is_weekend
from {{ ref('stg_agg_daily') }}
