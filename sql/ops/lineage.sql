-- Lineage: the latest run of every job, what it read, what it wrote and how it ended. To trace a bad table,
-- find the jobs listing it in `outputs`, then their `inputs`, and repeat upstream. FAIL or a missing COMPLETE
-- (state START long after `started`) is where to look first.
WITH runs AS (
  SELECT job, run_id, min(event_time) AS started, max_by(event_type, event_time) AS state,
         first(inputs) AS inputs, first(outputs) AS outputs
  FROM {lineage_events}
  GROUP BY job, run_id
)
SELECT job, state, started, inputs, outputs
FROM (SELECT *, row_number() OVER (PARTITION BY job ORDER BY started DESC) AS n FROM runs)
WHERE n = 1
ORDER BY job
