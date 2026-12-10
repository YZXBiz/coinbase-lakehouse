#!/usr/bin/env bash
# Run inside the jobmanager. Changing the SQL changes the operator graph, so state from an older version may not
# restore: then start without a savepoint, from the earliest offsets. The upsert sink makes that replay idempotent
# for the raw topic's retention (7 days); a fill older than its trades is rewritten with a null bar.
#   job.sh start [SAVEPOINT]   submit the job, restoring from a savepoint when given
#   job.sh stop                stop with a savepoint and print its path
set -euo pipefail
JOB=realtime_slippage
case ${1:?start or stop} in
  start)
    {
      [[ -n ${2:-} ]] && echo "SET 'execution.state-recovery.path' = '$2';"
      sed "s|\${KAFKA_BOOTSTRAP}|${KAFKA_BOOTSTRAP:?}|g" "/opt/flink/jobs/$JOB.sql"
    } >"/tmp/$JOB.sql"
    /opt/flink/bin/sql-client.sh -f "/tmp/$JOB.sql"
    ;;
  stop)
    id=$(/opt/flink/bin/flink list -r | awk -v job="$JOB" '$0 ~ job {print $4}')
    [[ -n $id ]] || { echo "$JOB is not running" >&2; exit 1; }
    /opt/flink/bin/flink stop --savepointPath file:///flink-state/savepoints "$id"
    ;;
esac
