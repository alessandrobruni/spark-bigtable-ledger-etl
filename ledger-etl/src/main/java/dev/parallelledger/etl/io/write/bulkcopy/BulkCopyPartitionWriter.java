package dev.parallelledger.etl.io.write.bulkcopy;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Iterator;

import org.apache.spark.api.java.function.ForeachPartitionFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.util.LongAccumulator;

import com.microsoft.sqlserver.jdbc.SQLServerBulkCopy;
import com.microsoft.sqlserver.jdbc.SQLServerBulkCopyOptions;
import com.microsoft.sqlserver.jdbc.SQLServerException;

/**
 * Writes one Spark partition with the driver's bulk copy API, on its own connection and in its own transaction:
 * the partition is written entirely or not at all.
 * <p>
 * Spark serializes this object and runs one copy per partition, in parallel, so it holds only plain values and
 * no Spring bean. The password travels with the task: fine in local mode; in a cluster it would come from a
 * secret store on the executors.
 */
final class BulkCopyPartitionWriter implements ForeachPartitionFunction<Row> {

    private final String url;
    private final String username;
    private final String password;
    private final String table;
    private final StructType schema;
    private final int batchSize;
    private final LongAccumulator connections;
    private final LongAccumulator rows;

    BulkCopyPartitionWriter(String url, String username, String password, String table, StructType schema,
                            int batchSize, LongAccumulator connections, LongAccumulator rows) {
        this.url = url;
        this.username = username;
        this.password = password;
        this.table = table;
        this.schema = schema;
        this.batchSize = batchSize;
        this.connections = connections;
        this.rows = rows;
    }

    @Override
    public void call(Iterator<Row> partition) throws Exception {
        if (!partition.hasNext()) {
            return; // an empty partition opens no connection
        }
        try (Connection connection = DriverManager.getConnection(url, username, password);
             SQLServerBulkCopy bulkCopy = new SQLServerBulkCopy(connection)) {
            connection.setAutoCommit(false);
            bulkCopy.setBulkCopyOptions(options());
            bulkCopy.setDestinationTableName(table);
            for (String column : schema.fieldNames()) {
                bulkCopy.addColumnMapping(column, column); // by name: the column order does not matter
            }
            RowBulkData data = new RowBulkData(schema, partition);
            try {
                bulkCopy.writeToServer(data);
                connection.commit();
            } catch (Exception e) {
                connection.rollback();
                throw e;
            }
            connections.add(1);
            rows.add(data.rowsRead());
        }
    }

    private SQLServerBulkCopyOptions options() throws SQLServerException {
        SQLServerBulkCopyOptions options = new SQLServerBulkCopyOptions();
        options.setTableLock(true);      // TABLOCK: on a heap, bulk loads from several connections run together
        options.setBatchSize(batchSize); // rows sent to the server per batch
        options.setKeepNulls(true);      // NULL stays NULL: column defaults are not applied
        options.setBulkCopyTimeout(0);   // no time limit: a large partition can take minutes
        return options;
    }
}
