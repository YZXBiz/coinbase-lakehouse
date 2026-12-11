-- SLOs now: each SLO's latest evaluation, its error budget and burn rates. A page means the 6h and 1h burn rates
-- are both >= 6 (a 7-day budget gone in about a day); a ticket means the 3d and 6h rates are both >= 1. A null SLI
-- means no runs recorded the SLO's checks in 7 days: the pipeline is not running (worse than a bad SLI), or the
-- checks are off (trading_reconciliation without the trading source, CDC=false).
SELECT slo, data_product, target, round(sli, 4) AS sli, round(budget_remaining, 3) AS budget_remaining,
       round(burn_rate_1h, 2) AS burn_1h, round(burn_rate_6h, 2) AS burn_6h, round(burn_rate_3d, 2) AS burn_3d,
       alert, window_runs, bad_runs, evaluated_at
FROM (SELECT *, row_number() OVER (PARTITION BY slo ORDER BY evaluated_at DESC) AS n FROM {slo_status})
WHERE n = 1
ORDER BY alert IS NULL, budget_remaining
