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

/**
 * Template for the Spark computations: subclasses say what to compute and where to write it,
 * this class handles the scheduler pool, the job tag used for cancellation and the timing.
 * {@link SqlServerComputation} writes to SQL Server; other destinations (Bigtable) extend this class directly.
 * Stateless: everything a run needs is passed in or created inside run(), so one instance serves any thread.
 */
public abstract class SparkComputation implements LedgerComputation {

    private static final String POOL = "spark.scheduler.pool";

    protected final SparkSession spark;

    protected SparkComputation(SparkSession spark) {
        this.spark = spark;
    }

    /** The output rows, built from the temp views prepared by SparkSourceData. */
    protected abstract Dataset<Row> compute(RunScope scope);

    /** Writes the rows to the destination and returns how many were written. */
    protected abstract long write(Dataset<Row> rows, RunScope scope);

    @Override
    public final ComputationResult run(RunScope scope) {
        long start = System.nanoTime();
        SparkContext context = spark.sparkContext();
        // Both are thread-local in Spark: they apply to the jobs started by this thread only.
        context.setLocalProperty(POOL, name());   // own FAIR pool: cores freed by others are shared fairly
        context.addJobTag(jobTag());              // lets cancel() stop exactly this computation's jobs
        try {
            long rows = write(compute(scope), scope);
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
