package dev.parallelledger.api;

/**
 * Inputs shared by all computations: prepared once before they start in parallel, released after the last one.
 * Preparing them before the threads start means the threads only read shared data, never build it.
 */
public interface RunResources {

    /** Loads the shared inputs for the scope. Called by one thread, before the computations start. */
    void prepare(RunScope scope);

    /** Frees the shared inputs. Called by one thread, after every computation has ended. */
    void release();
}
