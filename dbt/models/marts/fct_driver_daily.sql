-- Driver x day behaviour, the grain a pricing team usually wants for trend charts.
with trips as (
    select * from {{ ref('stg_trips') }}
)

select
    driver_id,
    trip_date,
    count(*)                                         as trips,
    round(sum(distance_miles), 2)                    as miles,
    round(sum(duration_min), 1)                      as minutes_driven,
    sum(hard_brakes)                                 as hard_brakes,
    round(100.0 * sum(speeding_seconds)  / nullif(sum(driving_seconds), 0), 2) as speeding_pct,
    round(100.0 * sum(phone_use_seconds) / nullif(sum(driving_seconds), 0), 2) as phone_use_pct,
    max(max_speed_mph)                               as max_speed_mph
from trips
group by driver_id, trip_date
