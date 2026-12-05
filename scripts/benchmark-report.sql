-- Benchmark report for one session of scripts/benchmark.cmd (or benchmark.sh).
-- The scripts run it with sqlcmd -v SESSION=<label>. In DBeaver, replace $(SESSION) with the label the script printed.
--
--   calc_s          wall time of the computations: first start to last end (from out.job_audit)
--   sum_of_calcs_s  the computation durations added up: what a serial run would take, roughly
--   step_s          the whole runComputations step: read and cache the sources, then calc_s
--   job_s           the whole job, all five steps
--
-- The first run of each mode is a warm-up (SQL Server buffer pool, OS file cache): listed, but left out of the summary.
SET NOCOUNT ON;

WITH runs AS (
    SELECT je.JOB_EXECUTION_ID AS id,
           bench.PARAMETER_VALUE AS mode,
           ROW_NUMBER() OVER (PARTITION BY bench.PARAMETER_VALUE ORDER BY je.JOB_EXECUTION_ID) AS run_no,
           DATEDIFF_BIG(MILLISECOND, se.START_TIME, se.END_TIME) AS step_ms,
           DATEDIFF_BIG(MILLISECOND, je.START_TIME, je.END_TIME) AS job_ms
    FROM batch.BATCH_JOB_EXECUTION je
    JOIN batch.BATCH_JOB_EXECUTION_PARAMS bench
      ON bench.JOB_EXECUTION_ID = je.JOB_EXECUTION_ID AND bench.PARAMETER_NAME = 'bench'
    JOIN batch.BATCH_JOB_EXECUTION_PARAMS ses
      ON ses.JOB_EXECUTION_ID = je.JOB_EXECUTION_ID AND ses.PARAMETER_NAME = 'bench.session'
    JOIN batch.BATCH_STEP_EXECUTION se
      ON se.JOB_EXECUTION_ID = je.JOB_EXECUTION_ID AND se.STEP_NAME = 'runComputations'
    WHERE je.STATUS = 'COMPLETED'
      AND ses.PARAMETER_VALUE = '$(SESSION)'
),
calc AS (
    SELECT job_execution_id AS id,
           DATEDIFF_BIG(MILLISECOND,
                        MIN(DATEADD(MILLISECOND, -CAST(duration_ms AS INT), finished_at)),
                        MAX(finished_at)) AS calc_ms,
           SUM(duration_ms) AS sum_ms
    FROM out.job_audit
    GROUP BY job_execution_id
)
SELECT r.run_no,
       r.mode,
       CASE WHEN r.run_no = 1 THEN 'warm-up' ELSE '' END AS note,
       CAST(c.calc_ms / 1000.0 AS DECIMAL(6, 1)) AS calc_s,
       CAST(c.sum_ms  / 1000.0 AS DECIMAL(6, 1)) AS sum_of_calcs_s,
       CAST(r.step_ms / 1000.0 AS DECIMAL(6, 1)) AS step_s,
       CAST(r.job_ms  / 1000.0 AS DECIMAL(6, 1)) AS job_s
INTO #runs
FROM runs r
JOIN calc c ON c.id = r.id;

-- Every run, warm-ups included.
SELECT run_no, mode, note, calc_s, sum_of_calcs_s, step_s, job_s
FROM #runs
ORDER BY run_no, mode;

-- Summary per mode, without the warm-ups: median, minimum, maximum.
SELECT DISTINCT
       mode,
       COUNT(*) OVER (PARTITION BY mode) AS runs,
       CAST(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY calc_s) OVER (PARTITION BY mode) AS DECIMAL(6, 1)) AS calc_median_s,
       MIN(calc_s) OVER (PARTITION BY mode) AS calc_min_s,
       MAX(calc_s) OVER (PARTITION BY mode) AS calc_max_s,
       CAST(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY step_s) OVER (PARTITION BY mode) AS DECIMAL(6, 1)) AS step_median_s,
       CAST(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY job_s) OVER (PARTITION BY mode) AS DECIMAL(6, 1)) AS job_median_s
FROM #runs
WHERE note = ''
ORDER BY mode;

DROP TABLE #runs;
GO
