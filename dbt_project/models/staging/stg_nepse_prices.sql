with source as (

    select * from {{source('raw', 'daily_prices') }}
),

cleaned as  (
 select   trade_date ,
  UPPER(TRIM(symbol::text)) AS symbol,
  INITCAP(TRIM(security_name::text)) AS security_name,
  open_price::NUMERIC as open_price,
  high_price::NUMERIC as high_price,
  low_price::NUMERIC as low_price,
  close_price::NUMERIC as close_price,
  total_traded_quantity::numeric as total_traded_quantity,
  total_traded_value::numeric    as total_traded_value,
  previous_close::numeric        as previous_close,
  total_trades::numeric          as total_trades,
  average_traded_price::numeric  as average_traded_price,
  market_capitalization::numeric as market_capitalization,
  fifty_two_week_high::numeric   as fifty_two_week_high,
  fifty_two_week_low::numeric    as fifty_two_week_low,
  ingested_at
  from source 
  where  symbol is not null
      and close_price is not null
      and close_price > 0
)

 select * from cleaned









