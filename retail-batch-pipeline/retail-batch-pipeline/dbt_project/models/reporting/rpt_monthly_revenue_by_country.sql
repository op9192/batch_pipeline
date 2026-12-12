with sales as (
    select
        d.year_month,
        f.country,
        f.invoice_no,
        f.customer_id,
        f.is_cancellation,
        f.quantity,
        f.gross_revenue,
        f.cancellation_revenue,
        f.net_revenue
    from {{ ref('fct_sales') }} f
    inner join {{ ref('dim_date') }} d
        on f.date_key = d.date_key
)

select
    md5(concat_ws('|', year_month, country)) as report_row_key,
    year_month,
    country,
    count(distinct case when not is_cancellation then invoice_no end) as order_count,
    count(distinct case when not is_cancellation and customer_id <> 'UNKNOWN' then customer_id end) as active_customers,
    sum(quantity) as units_sold,
    round(sum(gross_revenue)::numeric, 2) as gross_revenue,
    round(sum(cancellation_revenue)::numeric, 2) as cancellation_revenue,
    round(sum(net_revenue)::numeric, 2) as net_revenue,
    round(
        case
            when sum(gross_revenue) > 0
            then abs(sum(cancellation_revenue)) * 100.0 / sum(gross_revenue)
            else 0.0
        end::numeric,
        2
    ) as cancellation_rate_pct,
    round(
        case
            when count(distinct case when not is_cancellation then invoice_no end) > 0
            then sum(gross_revenue) / count(distinct case when not is_cancellation then invoice_no end)
            else 0.0
        end::numeric,
        2
    ) as avg_order_value
from sales
group by year_month, country
order by year_month desc, net_revenue desc
