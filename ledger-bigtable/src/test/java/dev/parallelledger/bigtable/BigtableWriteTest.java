package dev.parallelledger.bigtable;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.util.LongAccumulator;
import org.junit.jupiter.api.Test;
import org.testcontainers.gcloud.BigtableEmulatorContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Query;
import com.google.cloud.bigtable.data.v2.models.TableId;

/** Table creation, the partition writer and reads by prefix, against the Bigtable emulator in Docker. */
@Testcontainers
class BigtableWriteTest {

    @Container
    static final BigtableEmulatorContainer EMULATOR = new BigtableEmulatorContainer(
            DockerImageName.parse("gcr.io/google.com/cloudsdktool/google-cloud-cli:594.0.0-emulators"));

    private static final String TABLE = "account_balances";

    private final StructType schema = new StructType()
            .add("row_key", DataTypes.StringType)
            .add("balance_eur", DataTypes.createDecimalType(19, 4))
            .add("line_count", DataTypes.LongType);

    @Test
    void writesTheRowsAndReadsTheHistoryOfOneAccountByPrefix() throws Exception {
        BigtableTarget target = new BigtableTarget("test-project", "test-instance", TABLE, EMULATOR.getEmulatorEndpoint());
        new BigtableTables(target);
        new BigtableTables(target); // second start: the table is already there, no error

        LongAccumulator written = new LongAccumulator();
        new BigtablePartitionWriter(target, schema, written).call(List.of(
                row("IT01#4000#2025-11", "120.5000", 3),
                row("IT01#4000#2025-10", "-80.0000", 2),
                row("IT01#5000#2025-11", "10.0000", 1)).iterator());
        assertThat(written.value()).isEqualTo(3);

        try (BigtableDataClient client = BigtableDataClient.create(target.dataSettings())) {
            List<String> keys = new ArrayList<>();
            for (var balance : client.readRows(Query.create(TableId.of(TABLE)).prefix("IT01#4000#"))) {
                keys.add(balance.getKey().toStringUtf8());
            }
            // Only the account asked for, months in key order.
            assertThat(keys).containsExactly("IT01#4000#2025-10", "IT01#4000#2025-11");
        }
    }

    @Test
    void aRerunReplacesTheValuesOfTheSameKeys() throws Exception {
        BigtableTarget target = new BigtableTarget("test-project", "test-instance", TABLE, EMULATOR.getEmulatorEndpoint());
        new BigtableTables(target);

        new BigtablePartitionWriter(target, schema, new LongAccumulator())
                .call(List.of(row("FR01#4000#2025-11", "1.0000", 1)).iterator());
        new BigtablePartitionWriter(target, schema, new LongAccumulator())
                .call(List.of(row("FR01#4000#2025-11", "2.0000", 2)).iterator());

        try (BigtableDataClient client = BigtableDataClient.create(target.dataSettings())) {
            // Old versions disappear only when Bigtable runs its garbage collection: reads ask for the latest.
            var balance = client.readRow(TableId.of(TABLE), "FR01#4000#2025-11", Filters.FILTERS.limit().cellsPerColumn(1));
            assertThat(balance.getCells(BigtableTables.FAMILY, "balance_eur").get(0).getValue().toStringUtf8())
                    .isEqualTo("2.0000");
            assertThat(balance.getCells(BigtableTables.FAMILY, "line_count").get(0).getValue().toStringUtf8())
                    .isEqualTo("2");
        }
    }

    private Row row(String key, String balance, long lines) {
        return new GenericRowWithSchema(new Object[] {key, new BigDecimal(balance), lines}, schema);
    }
}
