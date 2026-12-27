{{ config(
    partition_by={'field': 'delivery_date', 'data_type': 'date', 'granularity': 'month'},
    cluster_by=['zone', 'production_type']
) }}

-- One row per zone, 15-minute interval, production type and measure.
-- 'duplicate' types are excluded, so any sum over this table counts each
-- source once. category and is_renewable are kept on the fact so the
-- dashboard can group by them without a join.
select
    zone,
    ts_utc,
    ts_local,
    hour_local,
    delivery_date,
    resolution_minutes,
    production_type,
    category,
    is_renewable,
    measure,
    value_mw
from {{ ref('int_actual_generation__15min') }}
where category is distinct from 'duplicate'
