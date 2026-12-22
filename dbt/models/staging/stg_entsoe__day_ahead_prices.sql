-- One row per zone and interval, as in the source. Adds Rome-time columns
-- and the interval length; no rows are added, removed or aggregated.

select
    zone,
    ts_utc,
    -- Business questions are asked in Italian time.
    datetime(ts_utc, 'Europe/Rome') as ts_local,
    extract(hour from datetime(ts_utc, 'Europe/Rome')) as hour_local,
    -- The delivery day in Rome time, taken from the landing zone folders.
    delivery_date,
    case
        when ts_utc >= timestamp('{{ var("prices_15min_from_utc") }}') then 15
        else 60
    end as resolution_minutes,
    price_eur_mwh
from {{ source('entsoe', 'day_ahead_prices') }}
