-- Actual total load at one row per zone and 15-minute interval.
-- Hourly values (before the switch) are repeated for each quarter-hour.
with expanded as (
    {{ expand_to_15min(ref('stg_entsoe__actual_load')) }}
)

select
    zone,
    ts_utc,
    ts_local,
    hour_local,
    delivery_date,
    resolution_minutes,
    load_mw
from expanded
