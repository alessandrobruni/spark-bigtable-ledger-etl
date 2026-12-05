package dev.parallelledger.etl.io.write;

import java.util.List;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import dev.parallelledger.etl.io.IoProperties;

import static dev.parallelledger.api.logging.LogMarkers.MILESTONE;

/**
 * Appends datasets to SQL Server with the strategy named in application.yml (ledger.io.write-method).
 * Strategy pattern: every way of writing is a {@link WriteStrategy} bean, and this class picks one at startup.
 * A new way of writing is one new class; the generator and the output writer do not change.
 */
@Component
public class TableWriter {

    private static final Logger log = LoggerFactory.getLogger(TableWriter.class);

    private final WriteStrategy strategy;
    private final WriteAudit audit;

    public TableWriter(List<WriteStrategy> strategies, IoProperties io, WriteAudit audit) {
        this.audit = audit;
        this.strategy = strategies.stream()
                .filter(candidate -> candidate.method() == io.writeMethod())
                .findFirst()
                // Fail at startup, not in the middle of a job.
                .orElseThrow(() -> new IllegalStateException(
                        "No write strategy for ledger.io.write-method=" + io.writeMethod()));
        log.info(MILESTONE, "Writing to SQL Server with {} ({})", strategy.method(), strategy.getClass().getSimpleName());
    }

    /** Appends the rows, records the write in out.write_audit and returns the rows now in the table. */
    public long append(Dataset<Row> rows, String table) {
        long start = System.nanoTime();
        strategy.append(rows, table);
        long durationMs = (System.nanoTime() - start) / 1_000_000;
        return audit.record(strategy.method(), strategy.writers(), table, durationMs);
    }

    public WriteMethod method() {
        return strategy.method();
    }
}
