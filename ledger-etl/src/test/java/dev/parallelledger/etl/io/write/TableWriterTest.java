package dev.parallelledger.etl.io.write;

import java.util.ArrayList;
import java.util.List;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;

import dev.parallelledger.etl.io.IoProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The strategy is chosen from the configuration. No Spark and no database: the strategies are fakes. */
class TableWriterTest {

    /** Remembers the tables it was asked to write. */
    private static final class FakeStrategy implements WriteStrategy {
        private final WriteMethod method;
        private final List<String> tables = new ArrayList<>();

        FakeStrategy(WriteMethod method) {
            this.method = method;
        }

        @Override
        public WriteMethod method() {
            return method;
        }

        @Override
        public int writers() {
            return 1;
        }

        @Override
        public void append(Dataset<Row> rows, String table) {
            tables.add(table);
        }
    }

    /** Remembers what was recorded, and pretends the table now has 42 rows. */
    private final List<String> recorded = new ArrayList<>();
    private final WriteAudit audit = (method, writers, table, durationMs) -> {
        recorded.add(method + " " + table);
        return 42;
    };

    private static IoProperties config(WriteMethod method) {
        return new IoProperties(6, 10000, 4, 10000, method);
    }

    @Test
    void usesTheStrategyNamedInTheConfiguration() {
        FakeStrategy batch = new FakeStrategy(WriteMethod.JDBC_BATCH);
        FakeStrategy bulk = new FakeStrategy(WriteMethod.BULK_COPY);

        TableWriter writer = new TableWriter(List.of(batch, bulk), config(WriteMethod.BULK_COPY), audit);
        long rows = writer.append(null, "out.trial_balance");

        assertThat(writer.method()).isEqualTo(WriteMethod.BULK_COPY);
        assertThat(bulk.tables).containsExactly("out.trial_balance");
        assertThat(batch.tables).isEmpty();
        // Every write is recorded, with the method that did it.
        assertThat(recorded).containsExactly("BULK_COPY out.trial_balance");
        assertThat(rows).isEqualTo(42);
    }

    @Test
    void failsAtStartupWhenNoStrategyMatches() {
        List<WriteStrategy> onlyBatch = List.of(new FakeStrategy(WriteMethod.JDBC_BATCH));

        assertThatThrownBy(() -> new TableWriter(onlyBatch, config(WriteMethod.BULK_COPY), audit))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("BULK_COPY");
    }
}
