with bounds as (
    select
        min(invoice_date) as min_date,
        max(invoice_date) as max_date
    from {{ ref('stg_online_retail') }}
),

spine as (
    select
        generate_series(min_date, max_date, interval '1 day')::date as date_day
    from bounds
)

select
    cast(to_char(date_day, 'YYYYMMDD') as integer) as date_key,
    date_day,
    extract(year from date_day)::integer as year,
    extract(quarter from date_day)::integer as quarter,
    extract(month from date_day)::integer as month,
    trim(to_char(date_day, 'Month')) as month_name,
    to_char(date_day, 'YYYY-MM') as year_month,
    extract(week from date_day)::integer as week_of_year,
    extract(isodow from date_day)::integer as day_of_week,
    trim(to_char(date_day, 'Day')) as day_name,
    extract(isodow from date_day) in (6, 7) as is_weekend
from spine
order by date_day
