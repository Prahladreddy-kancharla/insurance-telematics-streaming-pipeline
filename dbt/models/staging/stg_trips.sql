select
    trip_id,
    driver_id,
    vehicle_id,
    cast(trip_start as timestamp)       as trip_start_at,
    cast(trip_end as timestamp)         as trip_end_at,
    cast(trip_date as date)             as trip_date,
    duration_min,
    distance_miles,
    max_speed_mph,
    avg_speed_mph,
    hard_brakes,
    hard_accels,
    speeding_seconds,
    phone_use_seconds,
    night_seconds,
    driving_seconds
from {{ source('gold', 'trip_summary') }}
where distance_miles > 0
