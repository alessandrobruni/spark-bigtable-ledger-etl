package dev.parallelledger.batch.parallel;

import java.util.Comparator;
import java.util.List;

import dev.parallelledger.api.LedgerComputation;

/**
 * Decides how to run the computations. Plain Java with its inputs in the constructor (the heap size included),
 * so every rule can be unit-tested without a JVM of a particular size.
 */
public final class ExecutionPolicy {

    private final OrchestrationProperties properties;
    private final long maxHeapMb;

    public ExecutionPolicy(OrchestrationProperties properties, long maxHeapBytes) {
        this.properties = properties;
        this.maxHeapMb = maxHeapBytes / (1024 * 1024);
    }

    public ExecutionPlan plan(List<LedgerComputation> computations) {
        if (properties.forceSerial()) {
            return serial(computations, "forced by configuration");
        }
        if (maxHeapMb < properties.serialBelowHeapMb()) {
            return serial(computations, "heap " + maxHeapMb + " MB is below " + properties.serialBelowHeapMb() + " MB");
        }
        int permits = Math.max(1, Math.min(properties.maxConcurrent(), computations.size()));
        // Heaviest first: with fewer permits than computations, starting the long ones early shortens the total time.
        List<LedgerComputation> heaviestFirst = computations.stream()
                .sorted(Comparator.comparingInt(LedgerComputation::weight).reversed())
                .toList();
        return new ExecutionPlan(true, permits, heaviestFirst, "at most " + permits + " at a time");
    }

    private static ExecutionPlan serial(List<LedgerComputation> computations, String reason) {
        // Lightest first: results arrive early, and a failure costs little.
        List<LedgerComputation> lightestFirst = computations.stream()
                .sorted(Comparator.comparingInt(LedgerComputation::weight))
                .toList();
        return new ExecutionPlan(false, 1, lightestFirst, reason);
    }
}
