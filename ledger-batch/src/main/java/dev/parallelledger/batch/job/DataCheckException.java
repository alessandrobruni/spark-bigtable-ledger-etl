package dev.parallelledger.batch.job;

/** A verification step found a problem in the data: the job stops with this message. */
public class DataCheckException extends RuntimeException {

    public DataCheckException(String message) {
        super(message);
    }
}
