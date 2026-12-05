package dev.parallelledger.etl.io.write;

/** How rows are written to SQL Server. Chosen in application.yml with ledger.io.write-method. */
public enum WriteMethod {

    /** Spark's JDBC writer with batched INSERT statements, several connections per table. */
    JDBC_BATCH,

    /** Same writer, but the SQL Server driver sends each batch with its bulk copy protocol. */
    BULK_COPY,

    /** Own writer with the driver's SQLServerBulkCopy API: table lock, several connections on a heap. */
    PARALLEL_BULK_COPY
}
