package dev.parallelledger.batch.parallel;

import java.util.List;

import dev.parallelledger.api.LedgerComputation;

/**
 * The decision for one run: in parallel or in series, how many at once, in which order, and why.
 * Immutable: decided once before the threads start, then only read.
 */
public record ExecutionPlan(boolean parallel, int permits, List<LedgerComputation> order, String reason) {

    public ExecutionPlan {
        order = List.copyOf(order);
    }
}
