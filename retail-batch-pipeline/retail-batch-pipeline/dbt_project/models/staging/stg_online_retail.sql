with source as (
    select *
    from {{ source('raw', 'online_retail_transactions') }}
),

typed as (
    select
        trim(invoice) as invoice_no,
        upper(trim(stock_code)) as stock_code,
        nullif(trim(description), '') as description,
        round(cast(nullif(trim(quantity), '') as numeric))::integer as quantity,
        cast(nullif(trim(invoice_date), '') as timestamp) as invoice_ts,
        cast(cast(nullif(trim(invoice_date), '') as timestamp) as date) as invoice_date,
        cast(nullif(trim(price), '') as numeric(12, 4)) as unit_price,
        nullif(regexp_replace(trim(customer_id), '\.0+$', ''), '') as customer_id,
        trim(country) as country,
        _row_num,
        _source_file,
        _load_date,
        _loaded_at
    from source
    where nullif(trim(invoice), '') is not null
      and nullif(trim(stock_code), '') is not null
      and nullif(trim(invoice_date), '') is not null
),

flagged as (
    select
        *,
        upper(invoice_no) like 'C%' as is_cancellation,
        upper(invoice_no) like 'A%' as is_debt_adjustment,
        (
            stock_code in (
                'POST', 'D', 'DOT', 'M', 'BANK CHARGES', 'AMAZONFEE',
                'CRUK', 'S', 'ADJUST', 'ADJUST2', 'B', 'C2', 'PADS',
                'TEST001', 'TEST002', 'SP1002'
            )
            or stock_code like 'GIFT_%'
            or not (stock_code ~ '^[0-9]{5}')
        ) as is_non_product_code,
        customer_id is null as is_guest_customer
    from typed
),

with_occurrence as (
    select
        *,
        (
            (not is_cancellation and quantity <= 0)
            or (is_cancellation and quantity >= 0)
            or unit_price <= 0
        ) as has_invalid_price_or_qty,
        -- Distinguish genuine repeated lines inside the same file from cross-sheet overlap
        row_number() over (
            partition by
                _source_file,
                invoice_no,
                stock_code,
                quantity,
                unit_price,
                invoice_ts,
                coalesce(customer_id, 'GUEST')
            order by _row_num asc
        ) as occurrence_num
    from flagged
),

keyed as (
    select
        md5(
            concat_ws(
                '|',
                invoice_no,
                stock_code,
                cast(quantity as text),
                cast(unit_price as text),
                to_char(invoice_ts, 'YYYY-MM-DD HH24:MI:SS'),
                coalesce(customer_id, 'GUEST'),
                cast(occurrence_num as text)
            )
        ) as sale_line_key,
        invoice_no,
        stock_code,
        description,
        quantity,
        invoice_ts,
        invoice_date,
        unit_price,
        round((quantity * unit_price)::numeric, 2) as line_revenue,
        customer_id,
        country,
        is_cancellation,
        is_debt_adjustment,
        is_non_product_code,
        is_guest_customer,
        has_invalid_price_or_qty,
        _row_num,
        _source_file,
        _load_date,
        _loaded_at
    from with_occurrence
),

deduplicated as (
    select
        *,
        row_number() over (
            partition by sale_line_key
            order by _load_date asc, _loaded_at asc, _source_file asc
        ) as cross_file_rank
    from keyed
)

select
    sale_line_key,
    invoice_no,
    stock_code,
    description,
    quantity,
    invoice_ts,
    invoice_date,
    unit_price,
    line_revenue,
    customer_id,
    country,
    is_cancellation,
    is_debt_adjustment,
    is_non_product_code,
    is_guest_customer,
    has_invalid_price_or_qty,
    _source_file,
    _load_date,
    _loaded_at
from deduplicated
where cross_file_rank = 1
