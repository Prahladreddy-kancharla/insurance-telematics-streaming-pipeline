select
    driver_id,
    trips,
    miles,
    hard_brakes_per_100mi,
    hard_accels_per_100mi,
    speeding_pct,
    phone_use_pct,
    night_pct,
    risk_score,
    risk_tier
from {{ source('gold', 'driver_scores') }}
