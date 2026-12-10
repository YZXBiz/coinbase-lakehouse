select
    fill_id,
    product_id,
    side,
    cast(filled_at as date) as day,
    notional,
    fee,
    bar_vwap,
    slippage_bps
from {{ source('gold', 'fills_execution') }}
