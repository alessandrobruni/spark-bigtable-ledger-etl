package dev.parallelledger.batch.job;

import org.springframework.batch.core.job.parameters.InvalidJobParametersException;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersValidator;

/** Runs before the job starts: with invalid parameters the job does not start at all. */
public class LedgerJobParametersValidator implements JobParametersValidator {

    @Override
    public void validate(JobParameters parameters) throws InvalidJobParametersException {
        LedgerJobParameters.parse(parameters);
    }
}
