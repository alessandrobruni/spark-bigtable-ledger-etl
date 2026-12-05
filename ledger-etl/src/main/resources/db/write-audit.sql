-- One row per write to SQL Server, whatever the write method: used to compare the methods.
-- Idempotent: run at every start.
IF OBJECT_ID('out.write_audit', 'U') IS NULL
CREATE TABLE out.write_audit (
    written_at    DATETIME2(3)  NOT NULL,   -- end of the write, UTC
    write_method  VARCHAR(20)   NOT NULL,   -- JDBC_BATCH, BULK_COPY, PARALLEL_BULK_COPY
    target_table  VARCHAR(128)  NOT NULL,   -- src.* = generator, out.* = job outputs and staging tables
    writers       INT           NOT NULL,   -- connections that wrote the table at the same time
    rows_written  BIGINT        NOT NULL,
    duration_ms   BIGINT        NOT NULL    -- the Spark write, including computing the rows
);

-- One row per table: the three methods side by side, medians over all recorded writes.
-- jdbc = JDBC_BATCH, bulk = BULK_COPY (driver option), pbulk = PARALLEL_BULK_COPY (own SQLServerBulkCopy writer).
-- To start a new comparison: TRUNCATE TABLE out.write_audit.
CREATE OR ALTER VIEW out.write_comparison AS
WITH per_method AS (
    SELECT DISTINCT
           target_table,
           write_method,
           COUNT(*) OVER (PARTITION BY target_table, write_method) AS writes,
           MAX(rows_written) OVER (PARTITION BY target_table, write_method) AS rows_written,
           PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY duration_ms)
               OVER (PARTITION BY target_table, write_method) AS median_ms
    FROM out.write_audit
)
SELECT target_table,
       MAX(rows_written) AS rows_written,
       MAX(CASE WHEN write_method = 'JDBC_BATCH' THEN writes END) AS jdbc_writes,
       CAST(MAX(CASE WHEN write_method = 'JDBC_BATCH' THEN median_ms END) / 1000.0 AS DECIMAL(9, 1)) AS jdbc_median_s,
       CAST(MAX(CASE WHEN write_method = 'JDBC_BATCH' THEN rows_written * 1000.0 / NULLIF(median_ms, 0) END) AS BIGINT) AS jdbc_rows_per_s,
       MAX(CASE WHEN write_method = 'BULK_COPY' THEN writes END) AS bulk_writes,
       CAST(MAX(CASE WHEN write_method = 'BULK_COPY' THEN median_ms END) / 1000.0 AS DECIMAL(9, 1)) AS bulk_median_s,
       CAST(MAX(CASE WHEN write_method = 'BULK_COPY' THEN rows_written * 1000.0 / NULLIF(median_ms, 0) END) AS BIGINT) AS bulk_rows_per_s,
       CAST(MAX(CASE WHEN write_method = 'JDBC_BATCH' THEN median_ms END)
            / NULLIF(MAX(CASE WHEN write_method = 'BULK_COPY' THEN median_ms END), 0) AS DECIMAL(6, 1)) AS bulk_speedup,
       MAX(CASE WHEN write_method = 'PARALLEL_BULK_COPY' THEN writes END) AS pbulk_writes,
       CAST(MAX(CASE WHEN write_method = 'PARALLEL_BULK_COPY' THEN median_ms END) / 1000.0 AS DECIMAL(9, 1)) AS pbulk_median_s,
       CAST(MAX(CASE WHEN write_method = 'PARALLEL_BULK_COPY' THEN rows_written * 1000.0 / NULLIF(median_ms, 0) END) AS BIGINT) AS pbulk_rows_per_s,
       CAST(MAX(CASE WHEN write_method = 'JDBC_BATCH' THEN median_ms END)
            / NULLIF(MAX(CASE WHEN write_method = 'PARALLEL_BULK_COPY' THEN median_ms END), 0) AS DECIMAL(6, 1)) AS pbulk_speedup
FROM per_method
GROUP BY target_table
