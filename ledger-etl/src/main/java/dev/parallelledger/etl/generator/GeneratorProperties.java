package dev.parallelledger.etl.generator;

import java.time.LocalDate;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.format.annotation.DateTimeFormat;

/**
 * Settings of the synthetic data generator (prefix "ledger.generator").
 * How the rows are written (method, connections, batch size) is set in ledger.io, as for the job outputs.
 *
 * @param entries         number of journal entries; each has 2 or 3 lines (about 2.65 on average)
 * @param seed            same seed, same data on every run
 * @param startDate       first day of the generated period
 * @param months          length of the generated period
 */
@ConfigurationProperties("ledger.generator")
public record GeneratorProperties(
        @DefaultValue("400000") long entries,
        @DefaultValue("42") long seed,
        @DefaultValue("2025-01-01") @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate startDate,
        @DefaultValue("24") int months) {

    /** Last day of the generated period. */
    public LocalDate endDate() {
        return startDate.plusMonths(months).minusDays(1);
    }
}
