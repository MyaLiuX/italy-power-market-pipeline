-- Actual generation at one row per zone, 15-minute interval, production
-- type and measure, with the category of each production type.
-- Hourly values (before the switch) are repeated for each quarter-hour.
with expanded as (
    {{ expand_to_15min(ref('stg_entsoe__actual_generation')) }}
),

production_types as (
    select production_type, category
    from {{ ref('production_type_categories') }}
)

-- Left join: a production type missing from the seed keeps its rows,
-- with a null category, instead of being dropped.
select
    e.zone,
    e.ts_utc,
    e.ts_local,
    e.hour_local,
    e.delivery_date,
    e.resolution_minutes,
    e.production_type,
    p.category,
    p.category = 'renewable' as is_renewable,
    e.measure,
    e.value_mw
from expanded as e
left join production_types as p using (production_type)
