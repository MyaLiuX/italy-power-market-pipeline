-- Day-ahead prices at one row per zone and 15-minute interval.
-- Hourly prices (before the switch) are repeated for each quarter-hour.
with expanded as (
    {{ expand_to_15min(ref('stg_entsoe__day_ahead_prices')) }}
)

select
    zone,
    ts_utc,
    ts_local,
    hour_local,
    delivery_date,
    resolution_minutes,
    price_eur_mwh
from expanded
