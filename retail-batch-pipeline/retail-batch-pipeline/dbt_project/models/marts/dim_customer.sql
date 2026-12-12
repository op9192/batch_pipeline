with valid_lines as (
    select
        customer_id,
        country,
        invoice_no,
        invoice_date,
        is_cancellation
    from {{ ref('stg_online_retail') }}
    where not is_debt_adjustment
      and not is_non_product_code
      and not has_invalid_price_or_qty
),

country_counts as (
    select
        customer_id,
        country,
        count(*) as line_count,
        row_number() over (
            partition by customer_id
            order by count(*) desc, max(invoice_date) desc, country asc
        ) as country_rank
    from valid_lines
    where customer_id is not null
    group by customer_id, country
),

customer_stats as (
    select
        customer_id,
        min(invoice_date) as first_order_date,
        max(invoice_date) as last_order_date,
        to_char(min(invoice_date), 'YYYY-MM') as first_order_month,
        count(distinct case when not is_cancellation then invoice_no end) as lifetime_orders
    from valid_lines
    where customer_id is not null
    group by customer_id
),

identified_customers as (
    select
        cs.customer_id,
        cc.country as primary_country,
        cs.first_order_date,
        cs.last_order_date,
        cs.first_order_month,
        cs.lifetime_orders,
        false as is_guest
    from customer_stats cs
    inner join country_counts cc
        on cs.customer_id = cc.customer_id
       and cc.country_rank = 1
),

guest_member as (
    select
        'UNKNOWN'::text as customer_id,
        'Multiple / Unspecified'::text as primary_country,
        min(invoice_date) as first_order_date,
        max(invoice_date) as last_order_date,
        to_char(min(invoice_date), 'YYYY-MM') as first_order_month,
        count(distinct case when not is_cancellation then invoice_no end) as lifetime_orders,
        true as is_guest
    from valid_lines
    where customer_id is null
)

select * from identified_customers
union all
select * from guest_member
