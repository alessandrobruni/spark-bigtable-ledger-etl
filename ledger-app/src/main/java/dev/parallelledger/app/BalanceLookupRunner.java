package dev.parallelledger.app;

import static dev.parallelledger.api.logging.LogMarkers.MILESTONE;

import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import dev.parallelledger.bigtable.BalanceLookup;

/**
 * With the "lookup" profile the application prints the balance history of one account from Bigtable and exits,
 * e.g. arguments "entity=IT01 account=4000". The job does not run.
 */
@Component
@Profile("lookup")
class BalanceLookupRunner implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(BalanceLookupRunner.class);

    private final BalanceLookup lookup;

    BalanceLookupRunner(BalanceLookup lookup) {
        this.lookup = lookup;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        String entity = argument(args, "entity");
        String account = argument(args, "account");
        List<String> history = lookup.history(entity, account);
        if (history.isEmpty()) {
            log.info(MILESTONE, "No balances for {}#{}: run the job with --ledger.bigtable.enabled=true first", entity, account);
            return;
        }
        log.info(MILESTONE, "Balance history of {}#{}: {} months", entity, account, history.size());
        history.forEach(line -> log.info(MILESTONE, line));
    }

    /** Reads "name=value" from the arguments, e.g. entity=IT01. */
    private static String argument(ApplicationArguments args, String name) {
        return args.getNonOptionArgs().stream()
                .filter(argument -> argument.startsWith(name + "="))
                .map(argument -> argument.substring(name.length() + 1))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException(
                        "Missing " + name + "=..., usage: entity=IT01 account=4000"));
    }
}
