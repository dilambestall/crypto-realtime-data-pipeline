select
    latest.symbol,
    latest.latest_price,
    latest.latest_volume,
    latest.latest_event_time,
    volume.minute_count,
    volume.total_trade_count,
    volume.total_volume,
    volume.avg_price,
    volume.min_price,
    volume.max_price,
    volume.first_minute_time,
    volume.last_minute_time
from {{ ref('mart_symbol_latest_price') }} as latest
left join (
    select
        symbol,
        count(*) as minute_count,
        sum(trade_count) as total_trade_count,
        sum(total_volume) as total_volume,
        avg(avg_price) as avg_price,
        min(min_price) as min_price,
        max(max_price) as max_price,
        min(minute_time) as first_minute_time,
        max(minute_time) as last_minute_time
    from {{ ref('mart_volume_by_minute') }}
    group by symbol
) as volume
    on latest.symbol = volume.symbol
