package dev.parallelledger.etl;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class ParallelLedgerEtlApplication {

    public static void main(String[] args) {
        // The process exit code mirrors the job status (non-zero when the job fails),
        // so a scheduler or a CI pipeline can react to failures.
        System.exit(SpringApplication.exit(SpringApplication.run(ParallelLedgerEtlApplication.class, args)));
    }
}
