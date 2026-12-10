-- One row per product and UTC day, rolled up from the audited 1-minute bars.
select
    product_id,
    day,
    min_by(open, minute)                  as open,
    max(high)                             as high,
    min(low)                              as low,
    max_by(close, minute)                 as close,
    sum(volume)                           as volume,
    sum(vwap * volume) / sum(volume)      as vwap,
    sum(trade_count)                      as trade_count,
    count(*)                              as active_minutes
from {{ ref('stg_bars') }}
group by product_id, day
