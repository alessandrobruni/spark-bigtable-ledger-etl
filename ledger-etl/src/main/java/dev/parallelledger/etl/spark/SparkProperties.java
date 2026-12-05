package dev.parallelledger.etl.spark;

import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Spark settings from application.yml (prefix "ledger.spark").
 *
 * @param appName   name shown in the Spark logs
 * @param master    where Spark runs: local[N] means inside this JVM, with N worker threads
 * @param uiEnabled Spark web UI on port 4040, off by default (see SparkConfig)
 * @param conf      any other Spark setting, passed as-is to the session
 */
@ConfigurationProperties("ledger.spark")
public record SparkProperties(
        @DefaultValue("spark-parallel-ledger-etl") String appName,
        @DefaultValue("local[*]") String master,
        @DefaultValue("false") boolean uiEnabled,
        Map<String, String> conf) {

    public SparkProperties {
        // Immutable copy: nobody can change the Spark settings after startup.
        conf = conf == null ? Map.of() : Map.copyOf(conf);
    }
}
