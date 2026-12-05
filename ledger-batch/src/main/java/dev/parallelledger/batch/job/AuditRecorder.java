package dev.parallelledger.batch.job;

import java.util.List;
import java.util.Map;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import dev.parallelledger.api.ComputationResult;
import dev.parallelledger.api.RunScope;

/** Writes one row per computation to out.job_audit and reads them back for the report. */
@Component
public class AuditRecorder {

    private final JdbcTemplate jdbc;

    public AuditRecorder(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void record(long jobExecutionId, RunScope scope, ComputationResult result) {
        jdbc.update("""
                INSERT INTO out.job_audit
                    (job_execution_id, computation, load_mode, period, status, rows_written, duration_ms, finished_at)
                VALUES (?, ?, ?, ?, 'COMPLETED', ?, ?, SYSUTCDATETIME())""",
                jobExecutionId, result.name(), scope.mode().name(),
                scope.period() == null ? null : scope.period().toString(),
                result.rowsWritten(), result.duration().toMillis());
    }

    public List<Map<String, Object>> results(long jobExecutionId) {
        return jdbc.queryForList("""
                SELECT computation, rows_written, duration_ms
                FROM out.job_audit
                WHERE job_execution_id = ?
                ORDER BY finished_at""", jobExecutionId);
    }
}
