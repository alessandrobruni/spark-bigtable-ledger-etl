package dev.parallelledger.bigtable;

import java.io.IOException;

import org.apache.spark.sql.SparkSession;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Active only with ledger.bigtable.enabled=true. It adds one more LedgerComputation bean; the job collects
 * all of them, so the parallel runner simply has a sixth computation to run, without any change.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "ledger.bigtable", name = "enabled", havingValue = "true")
public class BigtableConfig {

    @Bean
    BigtableTarget bigtableTarget(BigtableProperties properties) {
        return new BigtableTarget(properties.projectId(), properties.instanceId(), properties.table(),
                properties.emulatorHost());
    }

    @Bean
    BigtableTables bigtableTables(BigtableTarget target) throws IOException {
        return new BigtableTables(target);
    }

    @Bean
    BalanceLookup balanceLookup(BigtableTarget target) {
        return new BalanceLookup(target);
    }

    /** Depends on the tables bean, so the table exists before the computation can run. */
    @Bean
    AccountBalances accountBalances(SparkSession spark, BigtableTarget target, BigtableTables tables) {
        return new AccountBalances(spark, target);
    }
}
