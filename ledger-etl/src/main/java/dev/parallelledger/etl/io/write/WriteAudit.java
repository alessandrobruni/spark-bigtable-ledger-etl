package dev.parallelledger.etl.io.write;

/** Records every write, so the write methods can be compared on real runs. */
public interface WriteAudit {

    /**
     * Records one write and returns the rows now in the table.
     * In this project tables are always empty before a write (new, truncated or staging), so that is also
     * the number of rows written.
     */
    long record(WriteMethod method, int writers, String table, long durationMs);
}
