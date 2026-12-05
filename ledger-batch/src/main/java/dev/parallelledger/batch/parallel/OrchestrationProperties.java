package dev.parallelledger.batch.parallel;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * How the computations are run (prefix "ledger.orchestration").
 *
 * @param maxConcurrent     semaphore permits: how many computations run (and write to the database) at once
 * @param serialBelowHeapMb below this JVM heap, run one computation at a time: they would compete for memory
 * @param forceSerial       always run in series, e.g. to compare timings in the benchmarks
 */
@ConfigurationProperties("ledger.orchestration")
public record OrchestrationProperties(
        @DefaultValue("3") int maxConcurrent,
        @DefaultValue("2048") long serialBelowHeapMb,
        @DefaultValue("false") boolean forceSerial) {
}
