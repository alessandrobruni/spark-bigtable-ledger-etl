package dev.parallelledger.api;

import java.time.LocalDate;
import java.time.YearMonth;

/**
 * What a run has to process: the load mode, the month (UPDATE only) and optionally one entity.
 * Plain Java, so both the batch module and the Spark module can use it.
 *
 * @param mode   FULL or UPDATE
 * @param period month to recompute in UPDATE mode, null in FULL mode
 * @param entity entity code (e.g. IT01) to process a single company, null for all
 */
public record RunScope(LoadMode mode, YearMonth period, String entity) {

    /** First day of the period (inclusive), or null in FULL mode. */
    public LocalDate periodStart() {
        return period == null ? null : period.atDay(1);
    }

    /** First day after the period (exclusive), or null in FULL mode. */
    public LocalDate periodEnd() {
        return period == null ? null : period.plusMonths(1).atDay(1);
    }

    /** Short description for log messages, e.g. "UPDATE 2025-11 entity IT01". */
    public String describe() {
        return mode + (period == null ? "" : " " + period) + (entity == null ? "" : " entity " + entity);
    }
}
