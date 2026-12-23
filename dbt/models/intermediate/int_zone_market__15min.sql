-- One row per zone and 15-minute interval: price, demand, generation by
-- category and consumption. A full outer join keeps an interval even when
-- one dataset is missing it (e.g. generation on 2026-11-19 ends at
-- 09:30 UTC).
with prices as (
    select zone, ts_utc, delivery_date, resolution_minutes, price_eur_mwh
    from {{ ref('int_day_ahead_prices__15min') }}
),

load as (
    select zone, ts_utc, delivery_date, resolution_minutes, load_mw
    from {{ ref('int_actual_load__15min') }}
),

-- 'Actual Aggregated' is power output; 'Actual Consumption' is power drawn
-- from the grid by the units (pumping and charging for storage, auxiliary
-- use for plants). 'duplicate' types are excluded from every total.
generation as (
    select
        zone,
        ts_utc,
        any_value(delivery_date) as delivery_date,
        max(resolution_minutes) as resolution_minutes,
        sum(if(measure = 'Actual Aggregated' and category is distinct from 'duplicate', value_mw, null)) as generation_mw,
        sum(if(measure = 'Actual Aggregated' and category = 'renewable', value_mw, null)) as renewable_mw,
        sum(if(measure = 'Actual Aggregated' and category = 'fossil', value_mw, null)) as fossil_mw,
        sum(if(measure = 'Actual Consumption' and category is distinct from 'duplicate', value_mw, null)) as consumption_mw,
        sum(if(measure = 'Actual Consumption' and category = 'storage', value_mw, null)) as storage_consumption_mw
    from {{ ref('int_actual_generation__15min') }}
    group by zone, ts_utc
)

select
    zone,
    ts_utc,
    datetime(ts_utc, 'Europe/Rome') as ts_local,
    extract(hour from datetime(ts_utc, 'Europe/Rome')) as hour_local,
    coalesce(p.delivery_date, l.delivery_date, g.delivery_date) as delivery_date,
    p.price_eur_mwh,
    l.load_mw,
    g.generation_mw,
    g.renewable_mw,
    g.fossil_mw,
    g.consumption_mw,
    g.storage_consumption_mw,
    p.resolution_minutes as price_resolution_minutes,
    l.resolution_minutes as load_resolution_minutes,
    g.resolution_minutes as generation_resolution_minutes
from prices as p
full outer join load as l using (zone, ts_utc)
full outer join generation as g using (zone, ts_utc)
