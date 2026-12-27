{#
  Use a model's custom schema as the dataset name as is (`marts`),
  instead of dbt's default `<target dataset>_<custom schema>`
  (`staging_marts`). Models without a custom schema stay in the target
  dataset (`staging`).
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
