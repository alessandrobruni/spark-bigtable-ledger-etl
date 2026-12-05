package dev.parallelledger.etl.io;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * How Spark reads from and writes to SQL Server (prefix "ledger.io").
 *
 * @param readPartitions  parallel JDBC connections used to read the journal lines
 * @param fetchSize       rows fetched per round trip when reading
 * @param writePartitions maximum parallel JDBC connections used to write one output table
 * @param batchSize       rows per JDBC batch insert
 */
@ConfigurationProperties("ledger.io")
public record IoProperties(
        @DefaultValue("6") int readPartitions,
        @DefaultValue("10000") int fetchSize,
        @DefaultValue("4") int writePartitions,
        @DefaultValue("10000") int batchSize) {
}
