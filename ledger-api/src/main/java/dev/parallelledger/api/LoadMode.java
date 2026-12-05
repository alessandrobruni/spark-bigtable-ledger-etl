package dev.parallelledger.api;

/** How the output tables are loaded. */
public enum LoadMode {

    /** Recompute everything: drop indexes, truncate, bulk load, rebuild indexes. */
    FULL,

    /** Recompute one month only and replace it in the output tables. */
    UPDATE
}
