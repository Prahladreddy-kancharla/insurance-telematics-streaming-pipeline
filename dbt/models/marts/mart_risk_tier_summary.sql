-- Book-level view: how drivers and miles split across risk tiers.
-- This is the table a pricing analyst would use to size a telematics discount.
with drivers as (
    select * from {{ ref('stg_driver_scores') }}
),

totals as (
    select count(*) as all_drivers, sum(miles) as all_miles from drivers
)

select
    d.risk_tier,
    count(*)                                              as drivers,
    round(100.0 * count(*) / max(t.all_drivers), 1)       as pct_of_drivers,
    round(sum(d.miles), 0)                                as miles,
    round(100.0 * sum(d.miles) / max(t.all_miles), 1)     as pct_of_miles,
    round(avg(d.risk_score), 1)                           as avg_risk_score,
    round(avg(d.hard_brakes_per_100mi), 2)                as avg_hard_brakes_per_100mi,
    round(avg(d.speeding_pct), 2)                         as avg_speeding_pct,
    round(avg(d.phone_use_pct), 2)                        as avg_phone_use_pct
from drivers d
cross join totals t
group by d.risk_tier
