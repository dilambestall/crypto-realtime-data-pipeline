select
    symbol,
    minute_time,
    trade_count,
    avg_price,
    min_price,
    max_price,
    total_volume,
    latest_event_time,
    updated_at
from {{ source('crypto', 'gold_crypto_price_1m') }}
where symbol is not null
  and minute_time is not null
  and trade_count > 0
  and total_volume is not null