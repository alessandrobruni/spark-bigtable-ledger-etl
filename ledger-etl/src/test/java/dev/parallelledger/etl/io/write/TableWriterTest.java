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
        public void append(Dataset<Row> rows, String table) {
            tables.add(table);
        }
    }

    private static IoProperties config(WriteMethod method) {
        return new IoProperties(6, 10000, 4, 10000, method);
    }

    @Test
    void usesTheStrategyNamedInTheConfiguration() {
        FakeStrategy batch = new FakeStrategy(WriteMethod.JDBC_BATCH);
        FakeStrategy bulk = new FakeStrategy(WriteMethod.BULK_COPY);

        TableWriter writer = new TableWriter(List.of(batch, bulk), config(WriteMethod.BULK_COPY));
        writer.append(null, "out.trial_balance");

        assertThat(writer.method()).isEqualTo(WriteMethod.BULK_COPY);
        assertThat(bulk.tables).containsExactly("out.trial_balance");
        assertThat(batch.tables).isEmpty();
    }

    @Test
    void failsAtStartupWhenNoStrategyMatches() {
        List<WriteStrategy> onlyBatch = List.of(new FakeStrategy(WriteMethod.JDBC_BATCH));

        assertThatThrownBy(() -> new TableWriter(onlyBatch, config(WriteMethod.BULK_COPY)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("BULK_COPY");
    }
}
