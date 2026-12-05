package dev.parallelledger.etl.io.write;

import javax.sql.DataSource;

import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.stereotype.Component;

/**
 * Writes the audit rows to out.write_audit. Stateless and JdbcTemplate is thread-safe, so the parallel
 * computations can record their writes at the same time.
 */
@Component
public class JdbcWriteAudit implements WriteAudit {

    private final JdbcTemplate jdbc;

    public JdbcWriteAudit(DataSource dataSource, JdbcTemplate jdbc) {
        this.jdbc = jdbc;
        // At startup, in one thread: the table and the comparison view exist before any write.
        new ResourceDatabasePopulator(new ClassPathResource("db/write-audit.sql")).execute(dataSource);
    }

    @Override
    public long record(WriteMethod method, int writers, String table, long durationMs) {
        // Table names come from code, never from user input.
        Long rows = jdbc.queryForObject("SELECT COUNT_BIG(*) FROM " + table, Long.class);
        long written = rows == null ? 0 : rows;
        jdbc.update("""
                INSERT INTO out.write_audit (written_at, write_method, target_table, writers, rows_written, duration_ms)
                VALUES (SYSUTCDATETIME(), ?, ?, ?, ?, ?)""",
                method.name(), table, writers, written, durationMs);
        return written;
    }
}
