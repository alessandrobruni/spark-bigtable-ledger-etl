package dev.parallelledger.bigtable;

import java.math.BigDecimal;
import java.util.Iterator;

import org.apache.spark.api.java.function.ForeachPartitionFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.util.LongAccumulator;

import com.google.api.gax.batching.Batcher;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import com.google.cloud.bigtable.data.v2.models.TableId;

/**
 * Writes one Spark partition to Bigtable, with its own client. The first column of the rows is the row key;
 * every other column becomes a cell in family "b", named after the column, with the value as text.
 * <p>
 * Same pattern as the SQL Server bulk copy writer: Spark serializes this object and runs one copy per
 * partition, so it holds only plain values. The batcher groups the rows into bulk requests and sends them
 * in the background; close() sends what is left, waits, and throws if any row failed.
 */
final class BigtablePartitionWriter implements ForeachPartitionFunction<Row> {

    private final BigtableTarget target;
    private final StructType schema;
    private final LongAccumulator rows;

    BigtablePartitionWriter(BigtableTarget target, StructType schema, LongAccumulator rows) {
        this.target = target;
        this.schema = schema;
        this.rows = rows;
    }

    @Override
    public void call(Iterator<Row> partition) throws Exception {
        if (!partition.hasNext()) {
            return; // an empty partition opens no client
        }
        String[] columns = schema.fieldNames();
        long written = 0;
        try (BigtableDataClient client = BigtableDataClient.create(target.dataSettings());
             Batcher<RowMutationEntry, Void> batcher = client.newBulkMutationBatcher(TableId.of(target.tableId()))) {
            while (partition.hasNext()) {
                Row row = partition.next();
                RowMutationEntry entry = RowMutationEntry.create(row.getString(0));
                for (int i = 1; i < columns.length; i++) {
                    Object value = row.get(i);
                    if (value != null) {
                        entry.setCell(BigtableTables.FAMILY, columns[i], text(value));
                    }
                }
                batcher.add(entry);
                written++;
            }
        }
        rows.add(written);
    }

    /** Decimals without exponent ("1250.5000", never "1.2505E+3"), anything else with toString(). */
    private static String text(Object value) {
        return value instanceof BigDecimal decimal ? decimal.toPlainString() : value.toString();
    }
}
