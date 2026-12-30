{% macro generate_schema_name(custom_schema_name, node) -%}
    {# Write store_failures tables directly to iceberg.dq_failures instead of dq_failures_dq_failures #}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
