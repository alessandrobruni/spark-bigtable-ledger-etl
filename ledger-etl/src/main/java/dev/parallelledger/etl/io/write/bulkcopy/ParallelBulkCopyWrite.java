package dev.parallelledger.etl.io.write.bulkcopy;

import org.apache.spark.SparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.util.LongAccumulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import dev.parallelledger.etl.io.IoProperties;
import dev.parallelledger.etl.io.write.WriteMethod;
import dev.parallelledger.etl.io.write.WriteStrategy;

/**
 * Own bulk copy writer. Each Spark partition writes on its own connection with the driver's
 * {@code SQLServerBulkCopy} API, with a table lock (TABLOCK) and in its own transaction.
 * <p>
 * On a heap (a table without indexes) the bulk update locks of different connections are compatible, so up to
 * ledger.io.write-partitions loads run at the same time; with the simple recovery model they are also minimally
 * logged. A table with indexes gets one connection: parallel bulk loads into an indexed table failed with error
 * 4891 (see DriverBulkCopyWrite).
 */
@Component
public class ParallelBulkCopyWrite implements WriteStrategy {

    private static final Logger log = LoggerFactory.getLogger(ParallelBulkCopyWrite.class);

    private final IoProperties io;
    private final JdbcTemplate jdbc;
    private final String url;
    private final String username;
    private final String password;

    public ParallelBulkCopyWrite(IoProperties io, JdbcTemplate jdbc,
                                 @Value("${spring.datasource.url}") String url,
                                 @Value("${spring.datasource.username}") String username,
                                 @Value("${spring.datasource.password}") String password) {
        this.io = io;
        this.jdbc = jdbc;
        this.url = url;
        this.username = username;
        this.password = password;
    }

    @Override
    public WriteMethod method() {
        return WriteMethod.PARALLEL_BULK_COPY;
    }

    /** The most connections per table. Only a heap gets them all: see {@link #append}. */
    @Override
    public int writers() {
        return io.writePartitions();
    }

    @Override
    public void append(Dataset<Row> rows, String table) {
        boolean heap = isHeap(table);
        // Accumulators: the tasks add to them, this thread reads the totals when the write is over.
        SparkContext spark = rows.sparkSession().sparkContext();
        LongAccumulator connections = spark.longAccumulator();
        LongAccumulator written = spark.longAccumulator();

        // coalesce never adds partitions: a dataset with fewer partitions keeps them.
        rows.coalesce(heap ? writers() : 1)
                .foreachPartition(new BulkCopyPartitionWriter(url, username, password, table, rows.schema(),
                        io.batchSize(), connections, written));

        log.info("Bulk copy into {}: {} rows on {} connections{}", table, written.value(), connections.value(),
                heap ? "" : " (the table has indexes: one connection)");
    }

    /** True when the table has no index at all: sys.indexes then has only its heap row (type 0). */
    private boolean isHeap(String table) {
        Integer indexes = jdbc.queryForObject(
                "SELECT COUNT(*) FROM sys.indexes WHERE object_id = OBJECT_ID(?) AND type <> 0",
                Integer.class, table);
        return indexes != null && indexes == 0;
    }
}
