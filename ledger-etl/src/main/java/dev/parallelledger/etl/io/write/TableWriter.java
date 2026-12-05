package dev.parallelledger.etl.io.write;

import java.util.List;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import dev.parallelledger.etl.io.IoProperties;

/**
 * Appends datasets to SQL Server with the strategy named in application.yml (ledger.io.write-method).
 * Strategy pattern: every way of writing is a {@link WriteStrategy} bean, and this class picks one at startup.
 * A new way of writing is one new class; the generator and the output writer do not change.
 */
@Component
public class TableWriter {

    private static final Logger log = LoggerFactory.getLogger(TableWriter.class);

    private final WriteStrategy strategy;

    public TableWriter(List<WriteStrategy> strategies, IoProperties io) {
        this.strategy = strategies.stream()
                .filter(candidate -> candidate.method() == io.writeMethod())
                .findFirst()
                // Fail at startup, not in the middle of a job.
                .orElseThrow(() -> new IllegalStateException(
                        "No write strategy for ledger.io.write-method=" + io.writeMethod()));
        log.info("Writing to SQL Server with {} ({})", strategy.method(), strategy.getClass().getSimpleName());
    }

    public void append(Dataset<Row> rows, String table) {
        strategy.append(rows, table);
    }

    public WriteMethod method() {
        return strategy.method();
    }
}
