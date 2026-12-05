package dev.parallelledger.batch.parallel;

import java.util.List;

import dev.parallelledger.api.LedgerComputation;

/**
 * The decision for one run: how many computations at once, in which order, and why.
 * Immutable: decided once before the threads start, then only read.
 */
public record ExecutionPlan(int maxConcurrent, List<LedgerComputation> order, String reason) {

    public ExecutionPlan {
        order = List.copyOf(order);
    }

    public boolean parallel() {
        return maxConcurrent > 1;
    }
}
