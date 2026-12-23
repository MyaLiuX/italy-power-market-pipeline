{#
  Split each hourly row of a staging model into four 15-minute rows with
  the same value. Valid only because every value is a rate (EUR/MWh, MW):
  an energy amount (MWh) would have to be divided by four.

  resolution_minutes keeps the source resolution, so rows derived from an
  hourly value stay recognisable (60) after the split.
#}
{% macro expand_to_15min(relation) %}
    select
        src.* except (ts_utc, ts_local),
        timestamp_add(src.ts_utc, interval offset_minutes minute) as ts_utc,
        datetime_add(src.ts_local, interval offset_minutes minute) as ts_local
    from {{ relation }} as src
    cross join unnest(
        if(src.resolution_minutes = 60, [0, 15, 30, 45], [0])
    ) as offset_minutes
{% endmacro %}
