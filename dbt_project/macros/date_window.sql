{% macro date_window_filter(column_name) -%}
    {%- set start_date = var('start_date', none) -%}
    {%- set end_date = var('end_date', none) -%}
    {%- if start_date and end_date -%}
        cast({{ column_name }} as date) between date '{{ start_date }}' and date '{{ end_date }}'
    {%- elif start_date -%}
        cast({{ column_name }} as date) >= date '{{ start_date }}'
    {%- elif end_date -%}
        cast({{ column_name }} as date) <= date '{{ end_date }}'
    {%- else -%}
        1 = 1
    {%- endif -%}
{%- endmacro %}
