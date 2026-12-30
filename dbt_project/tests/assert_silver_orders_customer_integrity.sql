{{ config(
    severity='error',
    store_failures=true,
    tags=['silver', 'integrity', 'relationships', 'dag_gate']
) }}

{#
    Date-windowed referential integrity check:
    - Filters ONLY the child table (silver.fact_orders) by start_date/end_date.
    - Checks against the FULL parent table (silver.dim_customer) so returning
      customers created on earlier dates do not cause false positives.
    - Captures offending keys for investigation in iceberg.dq_failures.
#}
with orders as (
    select
        event_id,
        order_id,
        customer_id,
        event_time,
        amount,
        status
    from {{ source('silver', 'fact_orders') }}
    where {{ date_window_filter('event_time') }}
),
customers as (
    select distinct
        customer_id
    from {{ source('silver', 'dim_customer') }}
    where customer_id is not null
)
select
    o.event_id,
    o.order_id,
    o.customer_id,
    o.event_time,
    o.amount,
    o.status,
    'ORPHAN_CUSTOMER_ID' as failure_reason
from orders o
left join customers c
    on o.customer_id = c.customer_id
where o.customer_id is not null
  and c.customer_id is null
