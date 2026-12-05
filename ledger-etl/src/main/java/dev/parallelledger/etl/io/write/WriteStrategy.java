package dev.parallelledger.etl.io.write;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/**
 * One way of appending a Spark dataset to an existing SQL Server table (Strategy pattern).
 * Each implementation is a Spring bean; {@link TableWriter} picks the one named in the configuration.
 * Implementations: package {@code jdbc} (Spark's JDBC writer: batched INSERTs, or the driver's bulk option)
 * and package {@code bulkcopy} (own writer with the driver's SQLServerBulkCopy API).
 */
public interface WriteStrategy {

    /** The value of ledger.io.write-method that selects this strategy. */
    WriteMethod method();

    /** Connections that write one table at the same time. */
    int writers();

    /** Appends the rows to the table. The table must already exist. */
    void append(Dataset<Row> rows, String table);
}
