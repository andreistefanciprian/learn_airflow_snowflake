{#
  Use the schema named by each model instead of dbt's default
  <target_schema>_<custom_schema> convention. This keeps the learning project
  aligned with its existing RAW, CURATED, and ANALYTICS layers.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
