{{ config(
    severity='error',
    store_failures=true,
    tags=['gold', 'financial', 'dag_gate']
) }}

{#
    Financial invariant: verifies avg_order_value matches total_amount / order_count
    within amount_tolerance (default: 0.01) for every (report_date, country).
#}
with checked as (
    select
        report_date,
        country,
        order_count,
        total_amount,
        avg_order_value,
        cast(
            round(
                cast(total_amount as double) / nullif(order_count, 0),
                2
            ) as decimal(18, 2)
        ) as expected_avg_order_value
    from {{ source('gold', 'daily_orders_by_country') }}
    where {{ date_window_filter('report_date') }}
)
select
    report_date,
    country,
    order_count,
    total_amount,
    avg_order_value,
    expected_avg_order_value,
    cast(avg_order_value - expected_avg_order_value as decimal(18, 2)) as aov_diff
from checked
where expected_avg_order_value is null
   or abs(avg_order_value - expected_avg_order_value) > cast({{ var('amount_tolerance') }} as decimal(18, 2))
