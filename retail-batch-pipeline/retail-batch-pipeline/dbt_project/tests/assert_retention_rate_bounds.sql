-- Business-rule test: retention rate must be within (0, 100] and month 0 must equal 100%.
select *
from {{ ref('rpt_customer_retention') }}
where retention_rate_pct <= 0
   or retention_rate_pct > 100
   or (months_since_first_order = 0 and retention_rate_pct <> 100.00)
   or months_since_first_order < 0
