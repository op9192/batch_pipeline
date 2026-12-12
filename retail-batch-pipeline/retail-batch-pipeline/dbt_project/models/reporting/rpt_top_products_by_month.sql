with monthly_product as (
    select
        d.year_month,
        f.stock_code,
        p.product_description,
        sum(f.quantity) as units_sold,
        count(distinct case when not f.is_cancellation then f.invoice_no end) as order_count,
        round(sum(f.net_revenue)::numeric, 2) as net_revenue
    from {{ ref('fct_sales') }} f
    inner join {{ ref('dim_date') }} d
        on f.date_key = d.date_key
    inner join {{ ref('dim_product') }} p
        on f.stock_code = p.stock_code
    group by d.year_month, f.stock_code, p.product_description
),

monthly_totals as (
    select
        year_month,
        sum(net_revenue) as month_net_revenue
    from monthly_product
    group by year_month
),

ranked as (
    select
        mp.year_month,
        row_number() over (
            partition by mp.year_month
            order by mp.net_revenue desc, mp.units_sold desc, mp.stock_code asc
        ) as revenue_rank,
        mp.stock_code,
        mp.product_description,
        mp.units_sold,
        mp.order_count,
        mp.net_revenue,
        round(
            case
                when mt.month_net_revenue > 0
                then mp.net_revenue * 100.0 / mt.month_net_revenue
                else 0.0
            end::numeric,
            2
        ) as pct_of_month_revenue
    from monthly_product mp
    inner join monthly_totals mt
        on mp.year_month = mt.year_month
)

select
    md5(concat_ws('|', year_month, cast(revenue_rank as text))) as report_row_key,
    year_month,
    revenue_rank,
    stock_code,
    product_description,
    units_sold,
    order_count,
    net_revenue,
    pct_of_month_revenue
from ranked
where revenue_rank <= 10
order by year_month desc, revenue_rank asc
