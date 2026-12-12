{{
    config(
        materialized='incremental',
        unique_key='sale_line_key',
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

with staged as (
    select *
    from {{ ref('stg_online_retail') }}
    where not is_debt_adjustment
      and not is_non_product_code
      and not has_invalid_price_or_qty
    {% if is_incremental() %}
      and _loaded_at > (
          select coalesce(max(_loaded_at), '1900-01-01'::timestamptz)
          from {{ this }}
      )
    {% endif %}
)

select
    sale_line_key,
    invoice_no,
    cast(to_char(invoice_date, 'YYYYMMDD') as integer) as date_key,
    invoice_date,
    invoice_ts,
    coalesce(customer_id, 'UNKNOWN') as customer_id,
    stock_code,
    country,
    is_cancellation,
    is_guest_customer,
    quantity,
    unit_price,
    case when not is_cancellation then line_revenue else 0.00 end as gross_revenue,
    case when is_cancellation then line_revenue else 0.00 end as cancellation_revenue,
    line_revenue as net_revenue,
    _source_file,
    _load_date,
    _loaded_at
from staged
