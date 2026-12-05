package dev.parallelledger.etl.io;

import java.time.LocalDate;
import java.util.function.Function;

import dev.parallelledger.api.RunScope;

/**
 * An output table and how one month is identified in it, for UPDATE mode.
 *
 * @param name         schema-qualified table name, e.g. out.trial_balance
 * @param periodColumn column holding the month, e.g. period_month
 * @param periodValue  value of that column for the month being recomputed
 */
public record OutputTable(String name, String periodColumn, Function<RunScope, LocalDate> periodValue) {
}
