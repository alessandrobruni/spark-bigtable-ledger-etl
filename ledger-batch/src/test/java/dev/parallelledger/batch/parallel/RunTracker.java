package dev.parallelledger.batch.parallel;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Shared by the fake computations of one test: who started, and how many ran at the same time.
 * Written by several threads at once, so only thread-safe types.
 */
final class RunTracker {

    /** Names in the order the computations entered run(). CopyOnWriteArrayList: safe to add from many threads. */
    final List<String> started = new CopyOnWriteArrayList<>();

    private final AtomicInteger running = new AtomicInteger();
    private final AtomicInteger maxRunning = new AtomicInteger();

    void enter(String name) {
        started.add(name);
        int now = running.incrementAndGet();          // atomic: no update is lost between threads
        maxRunning.accumulateAndGet(now, Math::max);  // atomic "max": keeps the highest value ever seen
    }

    void exit() {
        running.decrementAndGet();
    }

    int maxRunning() {
        return maxRunning.get();
    }
}
