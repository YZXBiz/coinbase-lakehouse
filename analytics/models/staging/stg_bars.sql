select
    product_id,
    minute,
    cast(minute as date) as day,
    open,
    high,
    low,
    close,
    cast(volume as double) as volume,
    cast(vwap as double) as vwap,
    trade_count
from {{ source('gold', 'ohlcv_1m') }}
