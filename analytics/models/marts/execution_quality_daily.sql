-- How well fills executed against the market, per product, side and UTC day. Aggregated: no account ids.
-- Slippage is in basis points, positive = worse for the trader than the minute's VWAP; fills without a bar
-- (no trades in their minute) count in fills and notional but not in the slippage statistics.
select
    product_id,
    side,
    day,
    count(*)                                                                    as fills,
    sum(notional)                                                               as notional,
    sum(fee)                                                                    as fees,
    count(slippage_bps)                                                         as fills_with_bar,
    sum(slippage_bps * cast(notional as double))
        / sum(case when slippage_bps is not null then cast(notional as double) end) as slippage_bps_weighted,
    percentile_approx(slippage_bps, 0.5)                                        as slippage_bps_p50,
    percentile_approx(slippage_bps, 0.95)                                       as slippage_bps_p95,
    avg(case when slippage_bps > 0 then 1.0d when slippage_bps is not null then 0.0d end) as worse_than_vwap_share
from {{ ref('stg_fills') }}
group by product_id, side, day
