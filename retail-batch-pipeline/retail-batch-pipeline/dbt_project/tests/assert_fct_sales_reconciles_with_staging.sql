-- Reconciliation test: fct_sales net_revenue must equal filtered stg_online_retail to the penny.
with staged_total as (
    select round(coalesce(sum(line_revenue), 0)::numeric, 2) as total_rev
    from {{ ref('stg_online_retail') }}
    where not is_debt_adjustment
      and not is_non_product_code
      and not has_invalid_price_or_qty
),

fact_total as (
    select round(coalesce(sum(net_revenue), 0)::numeric, 2) as total_rev
    from {{ ref('fct_sales') }}
)

select
    s.total_rev as staged_revenue,
    f.total_rev as fact_revenue,
    abs(s.total_rev - f.total_rev) as variance
from staged_total s
cross join fact_total f
where abs(s.total_rev - f.total_rev) > 0.01
