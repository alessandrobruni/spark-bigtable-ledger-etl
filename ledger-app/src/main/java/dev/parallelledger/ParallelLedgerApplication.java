package dev.parallelledger;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Entry point. It sits in the root package, so component and properties scanning
 * covers every module: dev.parallelledger.batch, dev.parallelledger.etl, dev.parallelledger.app.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class ParallelLedgerApplication {

    public static void main(String[] args) {
        // The process exit code mirrors the job status (non-zero when the job fails),
        // so a scheduler or a CI pipeline can react to failures.
        System.exit(SpringApplication.exit(SpringApplication.run(ParallelLedgerApplication.class, args)));
    }
}
