select
    symbol,
    latest_price,
    latest_volume,
    latest_event_time,
    source,
    updated_at
from {{ source('crypto', 'gold_crypto_price_latest') }}
where symbol is not null
  and latest_price > 0