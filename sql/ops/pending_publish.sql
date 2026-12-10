-- Bars on gold's audit branch that main does not have yet (or has differently). Non-empty for longer than one
-- pipeline interval means DQ is blocking publish: check ops.dq_results for the failing check.
SELECT a.product_id, a.minute, a.close AS audit_close, m.close AS main_close, a.trade_count AS audit_trades
FROM {gold_bars} VERSION AS OF 'audit' a
LEFT JOIN {gold_bars} m
  ON m.product_id = a.product_id AND m.minute = a.minute
WHERE m.minute IS NULL OR m.close <> a.close OR m.trade_count <> a.trade_count
ORDER BY a.minute DESC
