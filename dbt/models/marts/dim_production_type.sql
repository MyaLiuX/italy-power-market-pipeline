-- One row per production type. 'duplicate' types are left out: they are
-- excluded from the generation fact table as well.
select
    production_type,
    category,
    category = 'renewable' as is_renewable
from {{ ref('production_type_categories') }}
where category != 'duplicate'
