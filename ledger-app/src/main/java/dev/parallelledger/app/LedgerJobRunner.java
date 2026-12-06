package dev.parallelledger.app;

import java.time.LocalDateTime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.ExitCodeGenerator;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import static dev.parallelledger.api.logging.LogMarkers.MILESTONE;

/**
 * Launches the ledger job from the command line arguments, e.g. "mode=UPDATE period=2025-11".
 * Used instead of Spring Boot's default runner because, in Spring Batch 6, a job with an incrementer
 * ignores the parameters given at launch. Here the arguments are kept and a unique run.at is added:
 * every launch is a new job instance, so a run can be repeated (the writes are idempotent).
 * The process exit code is 0 only when the job completes.
 */
@Component
@Profile("!generate & !lookup")
class LedgerJobRunner implements ApplicationRunner, ExitCodeGenerator {

    private static final Logger log = LoggerFactory.getLogger(LedgerJobRunner.class);

    private final JobOperator jobOperator;
    private final Job ledgerJob;
    private volatile int exitCode = 0;

    LedgerJobRunner(JobOperator jobOperator, Job ledgerJob) {
        this.jobOperator = jobOperator;
        this.ledgerJob = ledgerJob;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        JobParametersBuilder parameters = new JobParametersBuilder();
        for (String argument : args.getNonOptionArgs()) {
            int separator = argument.indexOf('=');
            if (separator <= 0) {
                throw new IllegalArgumentException("Job arguments must look like key=value, got: " + argument);
            }
            parameters.addString(argument.substring(0, separator), argument.substring(separator + 1));
        }
        parameters.addLocalDateTime("run.at", LocalDateTime.now());

        JobExecution execution = jobOperator.start(ledgerJob, parameters.toJobParameters());
        exitCode = execution.getStatus() == BatchStatus.COMPLETED ? 0 : 1;
        log.info(MILESTONE, "Job {} finished with status {}", ledgerJob.getName(), execution.getStatus());
    }

    @Override
    public int getExitCode() {
        return exitCode;
    }
}
