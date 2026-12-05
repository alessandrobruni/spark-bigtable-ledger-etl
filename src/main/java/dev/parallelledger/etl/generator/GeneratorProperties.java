package dev.parallelledger.etl.generator;

import java.time.LocalDate;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.format.annotation.DateTimeFormat;

/**
 * Settings of the synthetic data generator (prefix "ledger.generator").
 *
 * @param entries         number of journal entries; each has 2 or 3 lines (about 2.65 on average)
 * @param seed            same seed, same data on every run
 * @param startDate       first day of the generated period
 * @param months          length of the generated period
 * @param writePartitions maximum number of parallel JDBC connections used to load a table
 * @param batchSize       rows per JDBC batch insert
 */
@ConfigurationProperties("ledger.generator")
public record GeneratorProperties(
        @DefaultValue("400000") long entries,
        @DefaultValue("42") long seed,
        @DefaultValue("2025-01-01") @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate startDate,
        @DefaultValue("24") int months,
        @DefaultValue("4") int writePartitions,
        @DefaultValue("10000") int batchSize) {

    /** Last day of the generated period. */
    public LocalDate endDate() {
        return startDate.plusMonths(months).minusDays(1);
    }
}
