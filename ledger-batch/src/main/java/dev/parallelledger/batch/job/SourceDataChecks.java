package dev.parallelledger.batch.job;

import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import dev.parallelledger.api.RunScope;

import static dev.parallelledger.api.logging.LogMarkers.MILESTONE;

/**
 * Checks on the source tables, run before any computation (steps 2 and 3).
 * The queries run in SQL Server: the data does not need to travel to the application.
 */
@Component
public class SourceDataChecks {

    private static final Logger log = LoggerFactory.getLogger(SourceDataChecks.class);

    private final JdbcTemplate jdbc;

    public SourceDataChecks(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Step 2: the source tables are filled and the journal lines point to existing entities and accounts. */
    public void checkSourceData(RunScope params) {
        requireRows("src.entity", count("SELECT COUNT_BIG(*) FROM src.entity"));
        requireRows("src.account", count("SELECT COUNT_BIG(*) FROM src.account"));
        requireRows("src.fx_rate", count("SELECT COUNT_BIG(*) FROM src.fx_rate"));

        if (params.entity() != null
                && count("SELECT COUNT_BIG(*) FROM src.entity WHERE entity_code = ?", params.entity()) == 0) {
            throw new DataCheckException("Unknown entity " + params.entity());
        }

        Filter filter = Filter.of(params);
        long lines = count("SELECT COUNT_BIG(*) FROM src.journal_line l WHERE 1 = 1" + filter.sql(), filter.args());
        if (lines == 0) {
            throw new DataCheckException("No journal lines for " + params.describe());
        }

        long unknownAccounts = count("""
                SELECT COUNT_BIG(*) FROM src.journal_line l
                WHERE NOT EXISTS (SELECT 1 FROM src.account a WHERE a.account_id = l.account_id)""" + filter.sql(),
                filter.args());
        long unknownEntities = count("""
                SELECT COUNT_BIG(*) FROM src.journal_line l
                WHERE NOT EXISTS (SELECT 1 FROM src.entity e WHERE e.entity_id = l.entity_id)""" + filter.sql(),
                filter.args());
        if (unknownAccounts > 0 || unknownEntities > 0) {
            throw new DataCheckException(unknownAccounts + " journal lines with an unknown account and "
                    + unknownEntities + " with an unknown entity");
        }
        log.info(MILESTONE, "Source data check passed: {} journal lines for {}", lines, params.describe());
    }

    /** Step 3: every journal entry balances (debit = credit) and every currency has its exchange rate. */
    public void checkDataQuality(RunScope params) {
        Filter filter = Filter.of(params);

        List<Long> unbalanced = jdbc.queryForList("""
                SELECT TOP 5 l.entry_id FROM src.journal_line l
                WHERE 1 = 1""" + filter.sql() + """

                GROUP BY l.entry_id
                HAVING SUM(CASE WHEN l.side = 'D' THEN l.amount ELSE -l.amount END) <> 0
                ORDER BY l.entry_id""", Long.class, filter.args());
        if (!unbalanced.isEmpty()) {
            throw new DataCheckException("Unbalanced journal entries (debit <> credit), for example: " + unbalanced);
        }

        long missingRates = count("""
                SELECT COUNT_BIG(*) FROM (
                    SELECT DISTINCT l.entry_date, l.currency_code FROM src.journal_line l
                    WHERE 1 = 1""" + filter.sql() + """

                ) AS used
                WHERE NOT EXISTS (SELECT 1 FROM src.fx_rate r
                                  WHERE r.rate_date = used.entry_date AND r.currency_code = used.currency_code)""",
                filter.args());
        if (missingRates > 0) {
            throw new DataCheckException(missingRates + " (date, currency) pairs used by journal lines have no exchange rate");
        }
        log.info(MILESTONE, "Data quality check passed: all entries balance and all exchange rates exist");
    }

    private long count(String sql, Object... args) {
        Long result = jdbc.queryForObject(sql, Long.class, args);
        return result == null ? 0 : result;
    }

    private static void requireRows(String table, long rows) {
        if (rows == 0) {
            throw new DataCheckException(table + " is empty: run the generator first (profile 'generate')");
        }
    }

    /** Extra WHERE conditions for the period and the entity, with their bind values (never concatenated values). */
    private record Filter(String sql, Object[] args) {

        static Filter of(RunScope params) {
            StringBuilder sql = new StringBuilder();
            List<Object> args = new ArrayList<>();
            if (params.period() != null) {
                sql.append(" AND l.entry_date >= ? AND l.entry_date < ?");
                args.add(params.periodStart());
                args.add(params.periodEnd());
            }
            if (params.entity() != null) {
                sql.append(" AND l.entity_id = (SELECT entity_id FROM src.entity WHERE entity_code = ?)");
                args.add(params.entity());
            }
            return new Filter(sql.toString(), args.toArray());
        }
    }
}
