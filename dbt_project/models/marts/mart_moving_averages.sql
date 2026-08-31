with stg as (

    
    select * from {{ ref('stg_nepse_prices') }}

),

with_averages as (
 select
     trade_date,
     symbol,
     security_name,
     close_price,
     ROUND(avg  (close_price) OVER (
        partition by symbol
        order by trade_date
        rows between 6 preceding and current row
     ),2) as moving_average_7d,
    round( avg (close_price) OVER (
        partition by symbol
        order by trade_date
        rows between 29 preceding and current row
     ),2) as moving_average_30d

     from stg





)
select * from with_averages

