package dev.parallelledger.batch.parallel;

/** A computation failed; the others were cancelled. */
public class ComputationFailedException extends RuntimeException {

    public ComputationFailedException(String computation, Throwable cause) {
        super("Computation '" + computation + "' failed: " + cause.getMessage(), cause);
    }
}
