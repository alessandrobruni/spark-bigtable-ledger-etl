package dev.parallelledger.etl.io;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import dev.parallelledger.etl.io.write.WriteMethod;

/**
 * How Spark reads from and writes to SQL Server (prefix "ledger.io").
 *
 * @param readPartitions  parallel JDBC connections used to read the journal lines
 * @param fetchSize       rows fetched per round trip when reading
 * @param writePartitions parallel connections that write one table (jdbc-batch and parallel-bulk-copy)
 * @param batchSize       rows per batch when writing
 * @param writeMethod     how rows are written: jdbc-batch, bulk-copy or parallel-bulk-copy (see {@link WriteMethod})
 */
@ConfigurationProperties("ledger.io")
public record IoProperties(
        @DefaultValue("6") int readPartitions,
        @DefaultValue("10000") int fetchSize,
        @DefaultValue("4") int writePartitions,
        @DefaultValue("10000") int batchSize,
        @DefaultValue("JDBC_BATCH") WriteMethod writeMethod) {
}
