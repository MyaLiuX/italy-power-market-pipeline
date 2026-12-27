{{ config(
    partition_by={'field': 'delivery_date', 'data_type': 'date', 'granularity': 'month'},
    cluster_by=['zone']
) }}

-- One row per zone and 15-minute interval: day-ahead price, total load,
-- generation by category and consumption. Stored as a partitioned table
-- for the dashboard; the logic lives in int_zone_market__15min.
select
    zone,
    ts_utc,
    ts_local,
    hour_local,
    delivery_date,
    price_eur_mwh,
    load_mw,
    generation_mw,
    renewable_mw,
    fossil_mw,
    consumption_mw,
    storage_consumption_mw,
    price_resolution_minutes,
    load_resolution_minutes,
    generation_resolution_minutes
from {{ ref('int_zone_market__15min') }}
