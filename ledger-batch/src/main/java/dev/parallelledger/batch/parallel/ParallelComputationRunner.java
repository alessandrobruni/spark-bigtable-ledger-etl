package dev.parallelledger.batch.parallel;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import dev.parallelledger.api.ComputationResult;
import dev.parallelledger.api.LedgerComputation;
import dev.parallelledger.api.RunScope;

import static dev.parallelledger.api.logging.LogMarkers.MILESTONE;

/**
 * Runs the computations as the policy decides: in parallel with a semaphore and fail-fast, or in series.
 * <p>
 * Parallel run:
 * <ul>
 *   <li>one virtual thread per computation: the threads only wait for Spark, so they cost almost nothing;</li>
 *   <li>a semaphore caps how many computations run at once, to protect the database;</li>
 *   <li>results are taken in completion order; at the first failure the others are cancelled
 *       (their Spark jobs stopped and their threads interrupted) and the step fails;</li>
 *   <li>the executor is closed with try-with-resources: close() waits for every thread, cancelled ones
 *       included, so nothing is still writing when the step reports its status.</li>
 * </ul>
 * Java 25 also has structured concurrency (StructuredTaskScope), which expresses this pattern directly,
 * but it is still a preview API, so this class uses a plain ExecutorService.
 */
public class ParallelComputationRunner {

    private static final Logger log = LoggerFactory.getLogger(ParallelComputationRunner.class);

    private final ExecutionPolicy policy;

    public ParallelComputationRunner(ExecutionPolicy policy) {
        this.policy = policy;
    }

    /**
     * Runs all computations and returns their results.
     *
     * @param onCompleted called for each successful result, in the caller's thread, as soon as it is available
     */
    public List<ComputationResult> runAll(List<LedgerComputation> computations, RunScope scope,
                                          Consumer<ComputationResult> onCompleted) {
        ExecutionPlan plan = policy.plan(computations);
        log.info(MILESTONE, "Running {} computations {} ({}): {}",
                computations.size(), plan.parallel() ? "in parallel" : "in series", plan.reason(),
                plan.order().stream().map(LedgerComputation::name).toList());
        return plan.parallel()
                ? runInParallel(plan, scope, onCompleted)
                : runInSeries(plan, scope, onCompleted);
    }

    private List<ComputationResult> runInSeries(ExecutionPlan plan, RunScope scope, Consumer<ComputationResult> onCompleted) {
        List<ComputationResult> results = new ArrayList<>();
        for (LedgerComputation computation : plan.order()) {
            ComputationResult result;
            try {
                result = runOne(computation, scope);
            } catch (RuntimeException e) {
                throw new ComputationFailedException(computation.name(), e);   // the next ones never start
            }
            onCompleted.accept(result);
            results.add(result);
        }
        return results;
    }

    private List<ComputationResult> runInParallel(ExecutionPlan plan, RunScope scope, Consumer<ComputationResult> onCompleted) {
        Semaphore permits = new Semaphore(plan.permits());
        try (ExecutorService executor = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("calc-", 1).factory())) {
            CompletionService<ComputationResult> completion = new ExecutorCompletionService<>(executor);
            Map<Future<ComputationResult>, LedgerComputation> running = new LinkedHashMap<>();
            for (LedgerComputation computation : plan.order()) {
                Future<ComputationResult> future = completion.submit(() -> {
                    permits.acquire();               // waits here when the limit is reached
                    try {
                        return runOne(computation, scope);
                    } finally {
                        permits.release();           // always given back, even when the computation fails
                    }
                });
                running.put(future, computation);
            }

            List<ComputationResult> results = new ArrayList<>();
            for (int i = 0; i < running.size(); i++) {
                Future<ComputationResult> done = completion.take();   // the next one to finish, whichever it is
                try {
                    ComputationResult result = done.get();
                    onCompleted.accept(result);
                    results.add(result);
                } catch (ExecutionException e) {
                    LedgerComputation failed = running.get(done);
                    cancelOthers(running, done);
                    throw new ComputationFailedException(failed.name(), e.getCause());
                }
            }
            return results;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for the computations", e);
        }
    }

    private static void cancelOthers(Map<Future<ComputationResult>, LedgerComputation> running,
                                     Future<ComputationResult> failed) {
        running.forEach((future, computation) -> {
            if (future != failed && !future.isDone()) {
                computation.cancel();       // stops its Spark jobs: an interrupt alone would not
                future.cancel(true);        // interrupts the thread, also one still waiting for a permit
                log.warn("Cancelled {} after a failure", computation.name());
            }
        });
    }

    private static ComputationResult runOne(LedgerComputation computation, RunScope scope) {
        log.info("Starting {}", computation.name());
        ComputationResult result = computation.run(scope);
        log.info(MILESTONE, "{} done: {} rows in {} s",
                result.name(), result.rowsWritten(), String.format("%.1f", result.duration().toMillis() / 1000.0));
        return result;
    }
}
