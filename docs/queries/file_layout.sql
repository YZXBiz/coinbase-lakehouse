-- Data files per silver partition. A high file count with a small average size means compaction is behind:
-- check the lakehouse_maintenance DAG.
SELECT
    partition,
    COUNT(*) AS data_files,
    SUM(record_count) AS records,
    ROUND(AVG(file_size_in_bytes) / 1024, 1) AS avg_file_kib
FROM {silver_trades}.files
GROUP BY partition
ORDER BY partition
