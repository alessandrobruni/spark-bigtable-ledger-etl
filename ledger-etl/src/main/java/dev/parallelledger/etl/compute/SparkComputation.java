package dev.parallelledger.etl.compute;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import org.apache.spark.SparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.springframework.core.io.ClassPathResource;

import dev.parallelledger.api.ComputationResult;
import dev.parallelledger.api.LedgerComputation;
import dev.parallelledger.api.RunScope;
import dev.parallelledger.etl.io.JdbcOutputWriter;
import dev.parallelledger.etl.io.OutputTable;

/**
 * Template for the Spark computations: subclasses say what to compute and where it goes,
 * this class handles the scheduler pool, the job tag used for cancellation, the write and the timing.
 * Stateless: everything a run needs is passed in or created inside run(), so one instance serves any thread.
 */
public abstract class SparkComputation implements LedgerComputation {

    private static final String POOL = "spark.scheduler.pool";

    protected final SparkSession spark;
    private final JdbcOutputWriter writer;

    protected SparkComputation(SparkSession spark, JdbcOutputWriter writer) {
        this.spark = spark;
        this.writer = writer;
    }

    /** The output rows, built from the temp views prepared by SparkSourceData. */
    protected abstract Dataset<Row> compute(RunScope scope);

    /** The output table and how a month is identified in it. */
    protected abstract OutputTable table();

    @Override
    public final ComputationResult run(RunScope scope) {
        long start = System.nanoTime();
        SparkContext context = spark.sparkContext();
        // Both are thread-local in Spark: they apply to the jobs started by this thread only.
        context.setLocalProperty(POOL, name());   // own FAIR pool: cores freed by others are shared fairly
        context.addJobTag(jobTag());              // lets cancel() stop exactly this computation's jobs
        try {
            long rows = writer.write(compute(scope), table(), scope);
            return new ComputationResult(name(), rows, Duration.ofNanos(System.nanoTime() - start));
        } finally {
            context.removeJobTag(jobTag());
            context.setLocalProperty(POOL, null);
        }
    }

    @Override
    public void cancel() {
        spark.sparkContext().cancelJobsWithTag(jobTag());
    }

    private String jobTag() {
        return "ledger-" + name();
    }

    /** Reads a Spark SQL file from resources/compute. */
    protected static String sql(String file) {
        try {
            return new ClassPathResource("compute/" + file).getContentAsString(StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read compute/" + file, e);
        }
    }
}
