-- Reconciliation test: sum of net_revenue in rpt_monthly_revenue_by_country must match fct_sales.
with fact_total as (
    select round(coalesce(sum(net_revenue), 0)::numeric, 2) as total_rev
    from {{ ref('fct_sales') }}
),

report_total as (
    select round(coalesce(sum(net_revenue), 0)::numeric, 2) as total_rev
    from {{ ref('rpt_monthly_revenue_by_country') }}
)

select
    f.total_rev as fact_revenue,
    r.total_rev as report_revenue,
    abs(f.total_rev - r.total_rev) as variance
from fact_total f
cross join report_total r
where abs(f.total_rev - r.total_rev) > 0.01
