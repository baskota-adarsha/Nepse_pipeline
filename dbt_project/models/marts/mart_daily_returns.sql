with stg as (
    
select * from {{ ref('stg_nepse_prices') }}
),

returns as  (
SELECT
trade_date,
symbol,
security_name,
open_price,
high_price,
low_price,
close_price,
previous_close,
total_traded_quantity,
total_traded_value,
case 
when previous_close is not null and previous_close > 0 
then ROUND(((close_price - previous_close) / previous_close) * 100.0, 2)
else 
null 
end as pct_change
from stg

)
select  * from returns









