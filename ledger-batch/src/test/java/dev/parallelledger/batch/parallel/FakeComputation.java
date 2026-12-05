package dev.parallelledger.batch.parallel;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import dev.parallelledger.api.ComputationResult;
import dev.parallelledger.api.LedgerComputation;
import dev.parallelledger.api.RunScope;

/**
 * A computation without real work: the test decides when it ends and whether it fails.
 * <ul>
 *   <li>{@link #blocking}: runs until the test calls {@code release.countDown()}, or until it is interrupted;</li>
 *   <li>{@link #quick}: ends at once;</li>
 *   <li>{@link #failing}: waits for a signal from the test, then throws.</li>
 * </ul>
 */
final class FakeComputation implements LedgerComputation {

    private static final long WAIT_SECONDS = 10;   // safety net: a broken runner fails the test instead of hanging it

    private final String name;
    private final int weight;
    private final RunTracker tracker;
    private final CountDownLatch failAfter;         // null: this computation does not fail

    /** Opens when run() starts: the test can wait for it. */
    final CountDownLatch started = new CountDownLatch(1);
    /** The test opens it to let run() end normally. */
    final CountDownLatch release = new CountDownLatch(1);

    // Written by the computation's thread, read by the test thread: volatile makes the new value visible.
    volatile boolean cancelled;
    volatile boolean interrupted;

    private FakeComputation(String name, int weight, RunTracker tracker, CountDownLatch failAfter) {
        this.name = name;
        this.weight = weight;
        this.tracker = tracker;
        this.failAfter = failAfter;
    }

    static FakeComputation blocking(String name, int weight, RunTracker tracker) {
        return new FakeComputation(name, weight, tracker, null);
    }

    static FakeComputation quick(String name, int weight, RunTracker tracker) {
        FakeComputation computation = blocking(name, weight, tracker);
        computation.release.countDown();
        return computation;
    }

    /** Throws as soon as {@code signal} opens, e.g. when another computation has started. */
    static FakeComputation failing(String name, int weight, RunTracker tracker, CountDownLatch signal) {
        return new FakeComputation(name, weight, tracker, signal);
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public int weight() {
        return weight;
    }

    @Override
    public ComputationResult run(RunScope scope) {
        tracker.enter(name);
        started.countDown();
        try {
            if (failAfter != null) {
                await(failAfter);
                throw new IllegalStateException(name + " failed on purpose");
            }
            await(release);
            return new ComputationResult(name, 1, Duration.ZERO);
        } finally {
            tracker.exit();
        }
    }

    @Override
    public void cancel() {
        cancelled = true;
    }

    private void await(CountDownLatch latch) {
        try {
            if (!latch.await(WAIT_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException(name + " waited too long");
            }
        } catch (InterruptedException e) {
            interrupted = true;                     // the runner cancelled this computation
            Thread.currentThread().interrupt();     // keep the interrupt flag, as good code should
            throw new IllegalStateException(name + " was interrupted", e);
        }
    }
}
