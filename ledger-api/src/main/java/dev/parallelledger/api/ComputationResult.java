package dev.parallelledger.api;

import java.time.Duration;

/**
 * What a computation wrote and how long it took.
 *
 * @param name        name of the computation
 * @param rowsWritten rows written to the output table
 * @param duration    time spent, from start to end of the write
 */
public record ComputationResult(String name, long rowsWritten, Duration duration) {
}
