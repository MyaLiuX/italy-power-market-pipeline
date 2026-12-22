-- One row per zone, interval, production type and measure, as in the
-- source. Adds Rome-time columns and the interval length; no rows are
-- added, removed or aggregated. Null values are kept as delivered.

select
    zone,
    ts_utc,
    -- Business questions are asked in Italian time.
    datetime(ts_utc, 'Europe/Rome') as ts_local,
    extract(hour from datetime(ts_utc, 'Europe/Rome')) as hour_local,
    -- The delivery day in Rome time, taken from the landing zone folders.
    delivery_date,
    case
        when ts_utc >= timestamp('{{ var("load_generation_15min_from_utc") }}') then 15
        else 60
    end as resolution_minutes,
    production_type,
    measure,
    value_mw
from {{ source('entsoe', 'actual_generation') }}
