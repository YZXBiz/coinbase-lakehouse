-- Commit history of gold: one row per snapshot. Use when a publish looks wrong or a bar changed unexpectedly;
-- any snapshot_id here can be read back with `SELECT ... FROM <table> VERSION AS OF <snapshot_id>`.
SELECT committed_at, snapshot_id, parent_id, operation, summary['added-records'] AS added_records
FROM {gold_bars}.snapshots
ORDER BY committed_at
