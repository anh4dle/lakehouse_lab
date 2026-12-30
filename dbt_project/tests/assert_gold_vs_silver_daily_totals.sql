{{ config(
    severity='error',
    store_failures=true,
    tags=['gold', 'reconciliation', 'financial', 'dag_gate']
) }}

{#
    Daily unjoined reconciliation between ALL Silver orders and ALL Gold rows.
    Catches orders silently dropped by Gold's INNER JOIN to dim_customer or
    missing/duplicated partitions between Silver and Gold.

    Failure condition:
      ABS(gold_order_count - silver_order_count) > count_tolerance
      OR ABS(gold_total_amount - silver_total_amount) > amount_tolerance
#}
with silver_daily as (
    select
        cast(date_trunc('day', event_time) as date) as report_date,
        count(order_id) as silver_order_count,
        cast(sum(amount) as decimal(18, 2)) as silver_total_amount,
        count(distinct customer_id) as silver_distinct_customers
    from {{ source('silver', 'fact_orders') }}
    where {{ date_window_filter('event_time') }}
    group by 1
),
gold_daily as (
    select
        report_date,
        cast(sum(order_count) as bigint) as gold_order_count,
        cast(sum(total_amount) as decimal(18, 2)) as gold_total_amount
    from {{ source('gold', 'daily_orders_by_country') }}
    where {{ date_window_filter('report_date') }}
    group by 1
),
reconciled as (
    select
        coalesce(g.report_date, s.report_date) as report_date,
        coalesce(s.silver_order_count, 0) as silver_order_count,
        coalesce(g.gold_order_count, 0) as gold_order_count,
        coalesce(s.silver_total_amount, cast(0 as decimal(18, 2))) as silver_total_amount,
        coalesce(g.gold_total_amount, cast(0 as decimal(18, 2))) as gold_total_amount,
        coalesce(g.gold_order_count, 0) - coalesce(s.silver_order_count, 0) as order_count_diff,
        cast(
            coalesce(g.gold_total_amount, cast(0 as decimal(18, 2)))
            - coalesce(s.silver_total_amount, cast(0 as decimal(18, 2)))
            as decimal(18, 2)
        ) as total_amount_diff,
        s.silver_distinct_customers,
        case
            when g.report_date is null then 'MISSING_IN_GOLD'
            when s.report_date is null then 'MISSING_IN_SILVER'
            when abs(coalesce(g.gold_order_count, 0) - coalesce(s.silver_order_count, 0)) > {{ var('count_tolerance') }}
                then 'ORDER_COUNT_MISMATCH'
            when abs(
                coalesce(g.gold_total_amount, cast(0 as decimal(18, 2)))
                - coalesce(s.silver_total_amount, cast(0 as decimal(18, 2)))
            ) > cast({{ var('amount_tolerance') }} as decimal(18, 2))
                then 'AMOUNT_MISMATCH'
            else 'OK'
        end as reconciliation_status
    from gold_daily g
    full outer join silver_daily s
        on g.report_date = s.report_date
)
select
    report_date,
    silver_order_count,
    gold_order_count,
    order_count_diff,
    silver_total_amount,
    gold_total_amount,
    total_amount_diff,
    silver_distinct_customers,
    reconciliation_status
from reconciled
where reconciliation_status != 'OK'
