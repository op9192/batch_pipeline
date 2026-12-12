with valid_lines as (
    select
        stock_code,
        description,
        invoice_date,
        invoice_ts
    from {{ ref('stg_online_retail') }}
    where not is_debt_adjustment
      and not is_non_product_code
      and not has_invalid_price_or_qty
),

description_ranked as (
    select
        stock_code,
        description,
        count(*) as occurrences,
        max(invoice_ts) as latest_seen_ts,
        row_number() over (
            partition by stock_code
            order by count(*) desc, max(invoice_ts) desc, description asc
        ) as desc_rank
    from valid_lines
    where description is not null
    group by stock_code, description
),

sku_bounds as (
    select
        stock_code,
        min(invoice_date) as first_seen_date,
        max(invoice_date) as last_seen_date
    from valid_lines
    group by stock_code
)

select
    sb.stock_code,
    coalesce(dr.description, 'Unknown Product') as product_description,
    sb.first_seen_date,
    sb.last_seen_date
from sku_bounds sb
left join description_ranked dr
    on sb.stock_code = dr.stock_code
   and dr.desc_rank = 1
