package dev.parallelledger.etl.io.write.jdbc;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;

import dev.parallelledger.etl.io.IoProperties;
import dev.parallelledger.etl.io.write.WriteStrategy;

/**
 * Common part of the strategies built on Spark's JDBC writer.
 * Subclasses only decide the connection URL and how many connections write one table.
 */
abstract class SparkJdbcWrite implements WriteStrategy {

    protected final IoProperties io;
    private final String url;
    private final String username;
    private final String password;

    protected SparkJdbcWrite(IoProperties io, String url, String username, String password) {
        this.io = io;
        this.url = url;
        this.username = username;
        this.password = password;
    }

    /** URL used for the writes: the application URL, plus any driver option the strategy needs. */
    protected String writeUrl(String applicationUrl) {
        return applicationUrl;
    }

    /** Each Spark partition writes on its own connection, so this is also the number of write partitions. */
    @Override
    public abstract int writers();

    @Override
    public final void append(Dataset<Row> rows, String table) {
        rows.write()
                .format("jdbc")
                .option("url", writeUrl(url))
                .option("user", username)
                .option("password", password)
                .option("dbtable", table)
                .option("batchsize", io.batchSize())
                // With more partitions than this, Spark merges them (coalesce) before writing.
                .option("numPartitions", writers())
                .mode(SaveMode.Append)
                .save();
    }
}
