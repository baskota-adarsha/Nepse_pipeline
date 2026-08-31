with returns as (
    select * from {{ ref('mart_daily_returns') }}
    where pct_change is not null
),

ranked as  (
select  * ,


row_number () over  (partition by trade_date order by pct_change desc) as gain_rank,
row_number () over  (partition by trade_date order by pct_change asc) as loss_rank
from 
returns
)

select
    trade_date,
    symbol,
    security_name,
    close_price,
    pct_change,
    case 
    when gain_rank <= 10 then 'top_gainer'
    when loss_rank <= 10 then 'top_loser' 
    end as mover_type
    from 
    ranked
    where gain_rank <=10 or loss_rank <=10
