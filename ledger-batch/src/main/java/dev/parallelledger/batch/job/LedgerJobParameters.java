package dev.parallelledger.batch.job;

import java.time.YearMonth;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.regex.Pattern;

import org.springframework.batch.core.job.parameters.InvalidJobParametersException;
import org.springframework.batch.core.job.parameters.JobParameters;

import dev.parallelledger.api.LoadMode;
import dev.parallelledger.api.RunScope;

/**
 * Turns Spring Batch job parameters into a {@link RunScope}, validating them in one place.
 * Example: mode=UPDATE period=2025-11 entity=IT01
 */
public final class LedgerJobParameters {

    public static final String MODE = "mode";
    public static final String PERIOD = "period";
    public static final String ENTITY = "entity";

    private static final Pattern ENTITY_CODE = Pattern.compile("[A-Z]{2}\\d{2}");

    private LedgerJobParameters() {
    }

    /** Parses the parameters; throws a clear message when they are missing, malformed or do not fit together. */
    public static RunScope parse(JobParameters parameters) throws InvalidJobParametersException {
        String modeValue = parameters.getString(MODE);
        if (modeValue == null || modeValue.isBlank()) {
            throw new InvalidJobParametersException("Missing parameter 'mode': use mode=FULL or mode=UPDATE");
        }
        LoadMode mode;
        try {
            mode = LoadMode.valueOf(modeValue.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new InvalidJobParametersException("Invalid mode '" + modeValue + "': use FULL or UPDATE");
        }

        String periodValue = parameters.getString(PERIOD);
        YearMonth period = null;
        if (periodValue != null && !periodValue.isBlank()) {
            if (mode == LoadMode.FULL) {
                throw new InvalidJobParametersException("'period' is only used with mode=UPDATE: FULL recomputes everything");
            }
            try {
                period = YearMonth.parse(periodValue.trim());
            } catch (DateTimeParseException e) {
                throw new InvalidJobParametersException("Invalid period '" + periodValue + "': expected yyyy-MM, e.g. 2025-11");
            }
        } else if (mode == LoadMode.UPDATE) {
            throw new InvalidJobParametersException("mode=UPDATE needs a period, e.g. period=2025-11");
        }

        String entity = parameters.getString(ENTITY);
        if (entity != null && !entity.isBlank()) {
            entity = entity.trim().toUpperCase(Locale.ROOT);
            if (!ENTITY_CODE.matcher(entity).matches()) {
                throw new InvalidJobParametersException("Invalid entity '" + entity + "': expected a code like IT01");
            }
        } else {
            entity = null;
        }
        return new RunScope(mode, period, entity);
    }
}
