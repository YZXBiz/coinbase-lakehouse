"""How every incremental job reads an Iceberg table: a streaming read that catches up, then stops.

The checkpoint remembers the last snapshot processed, so each run reads exactly the snapshots appended since
(skipping compaction, retention and erasure commits), and the job is scheduled like a batch.

Why `once=True` and not `availableNow=True`: Iceberg 1.12's availableNow plans every run from the query's
*initial* offset (the checkpoint's offsets/0), not from the last one committed. Once snapshot expiry removes the
snapshot the stream started on (3 days of retention), every run fails with "Cannot load current offset at
snapshot ..., the snapshot was expired or removed". `once` plans from the last committed offset, so expiry is
safe as long as each reader keeps up within the retention window. Found by tests/test_erasure.py; guarded by
tests/test_lakehouse.py::test_incremental_reads_survive_expiry_of_the_snapshot_they_started_on. Revisit if a
later Iceberg plans availableNow from the committed offset.
"""

from pyspark.errors import StreamingQueryException
from pyspark.sql import SparkSession
from pyspark.sql.streaming import DataStreamWriter

EXPIRED_POSITION = "the snapshot was expired or removed"


def catch_up(writer: DataStreamWriter) -> DataStreamWriter:
    """Everything new since the last committed offset, in one micro-batch, then stop."""
    return writer.trigger(once=True)


def position_expired(error: StreamingQueryException) -> bool:
    """The reader's last committed snapshot is gone: its table was quiet for longer than snapshot retention."""
    return EXPIRED_POSITION in str(error)


def reset_checkpoint(spark: SparkSession, path: str) -> None:
    """Delete a streaming checkpoint (local or gs://). Only for readers whose sink makes a full replay a no-op."""
    jvm, jsc = spark._jvm, spark._jsc
    if jvm is None or jsc is None:  # Spark Connect sessions have no JVM handle
        raise RuntimeError("resetting a checkpoint needs a classic (JVM-backed) Spark session")
    jvm_path = jvm.org.apache.hadoop.fs.Path(path)
    jvm_path.getFileSystem(jsc.hadoopConfiguration()).delete(jvm_path, True)
