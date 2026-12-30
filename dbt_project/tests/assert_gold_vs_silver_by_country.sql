{{ config(
    severity='error',
    store_failures=true,
    tags=['gold', 'reconciliation', 'financial', 'dag_gate']
) }}

{#
    Grain-level reconciliation: compares Silver aggregates (recomputing the same
    latest-customer lookup as src/utils/transform_script.py) against
    iceberg.gold.daily_orders_by_country per (report_date, country).

    Failure condition:
      Missing key on either side, OR
      ABS(gold_order_count - silver_order_count) > count_tolerance, OR
      ABS(gold_distinct_customers - silver_distinct_customers) > count_tolerance, OR
      ABS(gold_total_amount - silver_total_amount) > amount_tolerance
#}
with orders_windowed as (
    select
        cast(date_trunc('day', event_time) as date) as report_date,
        customer_id,
        order_id,
        amount
    from {{ source('silver', 'fact_orders') }}
    where {{ date_window_filter('event_time') }}
),
customers_latest as (
    select
        customer_id,
        country
    from (
        select
            customer_id,
            country,
            row_number() over (
                partition by customer_id
                order by event_time desc
            ) as rn
        from {{ source('silver', 'dim_customer') }}
    ) ranked
    where rn = 1
),
silver_agg as (
    select
        o.report_date,
        c.country,
        count(o.order_id) as silver_order_count,
        cast(sum(o.amount) as decimal(18, 2)) as silver_total_amount,
        count(distinct o.customer_id) as silver_distinct_customers
    from orders_windowed o
    inner join customers_latest c
        on o.customer_id = c.customer_id
    group by 1, 2
),
gold_agg as (
    select
        report_date,
        country,
        order_count as gold_order_count,
        total_amount as gold_total_amount,
        distinct_customers as gold_distinct_customers
    from {{ source('gold', 'daily_orders_by_country') }}
    where {{ date_window_filter('report_date') }}
),
reconciled as (
    select
        coalesce(g.report_date, s.report_date) as report_date,
        coalesce(g.country, s.country) as country,
        coalesce(s.silver_order_count, 0) as silver_order_count,
        coalesce(g.gold_order_count, 0) as gold_order_count,
        coalesce(g.gold_order_count, 0) - coalesce(s.silver_order_count, 0) as order_count_diff,
        coalesce(s.silver_total_amount, cast(0 as decimal(18, 2))) as silver_total_amount,
        coalesce(g.gold_total_amount, cast(0 as decimal(18, 2))) as gold_total_amount,
        cast(
            coalesce(g.gold_total_amount, cast(0 as decimal(18, 2)))
            - coalesce(s.silver_total_amount, cast(0 as decimal(18, 2)))
            as decimal(18, 2)
        ) as total_amount_diff,
        coalesce(s.silver_distinct_customers, 0) as silver_distinct_customers,
        coalesce(g.gold_distinct_customers, 0) as gold_distinct_customers,
        coalesce(g.gold_distinct_customers, 0) - coalesce(s.silver_distinct_customers, 0) as distinct_customers_diff,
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
            when abs(coalesce(g.gold_distinct_customers, 0) - coalesce(s.silver_distinct_customers, 0)) > {{ var('count_tolerance') }}
                then 'DISTINCT_CUSTOMERS_MISMATCH'
            else 'OK'
        end as reconciliation_status
    from gold_agg g
    full outer join silver_agg s
        on g.report_date = s.report_date
       and g.country = s.country
)
select
    report_date,
    country,
    silver_order_count,
    gold_order_count,
    order_count_diff,
    silver_total_amount,
    gold_total_amount,
    total_amount_diff,
    silver_distinct_customers,
    gold_distinct_customers,
    distinct_customers_diff,
    reconciliation_status
from reconciled
where reconciliation_status != 'OK'
