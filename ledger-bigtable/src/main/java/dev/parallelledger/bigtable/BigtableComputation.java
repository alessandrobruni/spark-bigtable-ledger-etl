package dev.parallelledger.bigtable;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.util.LongAccumulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import dev.parallelledger.api.RunScope;
import dev.parallelledger.etl.compute.SparkComputation;

/**
 * A computation whose output goes to a Bigtable table instead of SQL Server. Everything else comes from
 * {@link SparkComputation}: own FAIR pool, job tag for cancellation, timing; and from the runner: limit,
 * order, fail-fast and the audit row. The runner does not know that this computation writes elsewhere.
 */
public abstract class BigtableComputation extends SparkComputation {

    private static final Logger log = LoggerFactory.getLogger(BigtableComputation.class);

    private final BigtableTarget target;

    protected BigtableComputation(SparkSession spark, BigtableTarget target) {
        super(spark);
        this.target = target;
    }

    @Override
    protected final long write(Dataset<Row> rows, RunScope scope) {
        // The tasks add to the accumulator, this thread reads the total when the write is over.
        LongAccumulator written = spark.sparkContext().longAccumulator();
        rows.foreachPartition(new BigtablePartitionWriter(target, rows.schema(), written));
        log.info("Bigtable {}: {} rows written{}", target.tableId(), written.value(), target.emulator() ? " (emulator)" : "");
        return written.value();
    }
}
