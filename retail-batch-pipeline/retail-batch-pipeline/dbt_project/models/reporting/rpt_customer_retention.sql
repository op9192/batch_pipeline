with identified_purchases as (
    select
        customer_id,
        date_trunc('month', invoice_date)::date as activity_month,
        net_revenue
    from {{ ref('fct_sales') }}
    where customer_id <> 'UNKNOWN'
      and not is_cancellation
),

customer_cohorts as (
    select
        customer_id,
        min(activity_month) as cohort_month_date
    from identified_purchases
    group by customer_id
),

cohort_sizes as (
    select
        cohort_month_date,
        count(distinct customer_id) as cohort_size
    from customer_cohorts
    group by cohort_month_date
),

customer_monthly_activity as (
    select
        cc.cohort_month_date,
        ip.activity_month,
        (
            extract(year from age(ip.activity_month, cc.cohort_month_date))::integer * 12
            + extract(month from age(ip.activity_month, cc.cohort_month_date))::integer
        ) as months_since_first_order,
        ip.customer_id,
        ip.net_revenue
    from identified_purchases ip
    inner join customer_cohorts cc
        on ip.customer_id = cc.customer_id
),

aggregated as (
    select
        cma.cohort_month_date,
        cma.months_since_first_order,
        cs.cohort_size,
        count(distinct cma.customer_id) as retained_customers,
        round(sum(cma.net_revenue)::numeric, 2) as cohort_net_revenue
    from customer_monthly_activity cma
    inner join cohort_sizes cs
        on cma.cohort_month_date = cs.cohort_month_date
    group by cma.cohort_month_date, cma.months_since_first_order, cs.cohort_size
)

select
    md5(
        concat_ws(
            '|',
            to_char(cohort_month_date, 'YYYY-MM'),
            cast(months_since_first_order as text)
        )
    ) as report_row_key,
    to_char(cohort_month_date, 'YYYY-MM') as cohort_month,
    months_since_first_order,
    cohort_size,
    retained_customers,
    round((retained_customers * 100.0 / nullif(cohort_size, 0))::numeric, 2) as retention_rate_pct,
    cohort_net_revenue
from aggregated
order by cohort_month asc, months_since_first_order asc
