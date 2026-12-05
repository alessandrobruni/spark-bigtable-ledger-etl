package dev.parallelledger.api;

/**
 * One independent computation of the job (trial balance, income statement, ...).
 * The batch module runs them in parallel through this interface and never sees Spark:
 * the Spark implementations live in the etl module.
 */
public interface LedgerComputation {

    /** Short name used in logs and in the audit table, e.g. "trial-balance". */
    String name();

    /** Relative cost (1 = light). Decides the order: heaviest first in parallel, lightest first in series. */
    default int weight() {
        return 1;
    }

    /** Computes the output for the given scope, writes it, and reports what was written. */
    ComputationResult run(RunScope scope);

    /**
     * Stops the work of a running computation. Interrupting its thread is not enough when the work
     * happens elsewhere (for example in Spark tasks), so each implementation knows how to stop its own work.
     */
    default void cancel() {
    }
}
