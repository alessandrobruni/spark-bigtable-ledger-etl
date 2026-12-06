package dev.parallelledger.bigtable;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Where the Bigtable serving table lives (prefix "ledger.bigtable").
 *
 * @param enabled      false: the module adds nothing to the job
 * @param projectId    GCP project; any value works with the emulator
 * @param instanceId   Bigtable instance; any value works with the emulator
 * @param table        table with the monthly account balances
 * @param emulatorHost host:port of the local emulator; empty means the real Bigtable, with
 *                     Application Default Credentials (never a key file in the repository)
 */
@ConfigurationProperties("ledger.bigtable")
public record BigtableProperties(
        @DefaultValue("false") boolean enabled,
        @DefaultValue("ledger-local") String projectId,
        @DefaultValue("ledger") String instanceId,
        @DefaultValue("account_balances") String table,
        String emulatorHost) {
}
