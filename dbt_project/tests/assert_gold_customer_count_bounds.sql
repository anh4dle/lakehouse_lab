{{ config(
    severity='error',
    store_failures=true,
    tags=['gold', 'financial', 'validity', 'dag_gate']
) }}

{#
    Logical invariant: distinct_customers must never exceed order_count
    for any (report_date, country) grain.
#}
select
    report_date,
    country,
    order_count,
    distinct_customers,
    'DISTINCT_CUSTOMERS_EXCEEDS_ORDERS' as failure_reason
from {{ source('gold', 'daily_orders_by_country') }}
where {{ date_window_filter('report_date') }}
  and distinct_customers > order_count
