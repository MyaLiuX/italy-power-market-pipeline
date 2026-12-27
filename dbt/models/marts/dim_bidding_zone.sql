-- One row per bidding zone, from the reference seed.
select
    zone_code as zone,
    eic_code,
    zone_name,
    zone_type,
    valid_from,
    valid_to
from {{ ref('dim_zones') }}
