package dev.parallelledger.etl.io;

import java.util.List;
import java.util.Map;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.StorageLevel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import dev.parallelledger.api.RunResources;
import dev.parallelledger.api.RunScope;

import static dev.parallelledger.api.logging.LogMarkers.MILESTONE;

/**
 * Reads the source tables once, caches them and exposes them as Spark temp views, before the
 * computations start: four computations, one read. The views are only read while the threads run.
 * <ul>
 *   <li>ledger_entities, ledger_accounts, ledger_fx: small lookup tables</li>
 *   <li>ledger_monthly_rates: average and month-end rate per month and currency</li>
 *   <li>ledger_lines: journal lines up to the end of the period (all of them in FULL mode)</li>
 *   <li>ledger_period_lines: journal lines of the period only (same as ledger_lines in FULL mode)</li>
 * </ul>
 * No state in fields: views and cache live in the SparkSession and are found again by name in release().
 */
@Component
public class SparkSourceData implements RunResources {

    private static final Logger log = LoggerFactory.getLogger(SparkSourceData.class);

    private static final List<String> CACHED_VIEWS = List.of("ledger_entities", "ledger_accounts", "ledger_fx", "ledger_lines");
    private static final List<String> DERIVED_VIEWS = List.of("ledger_monthly_rates", "ledger_period_lines");

    private final SparkSession spark;
    private final JdbcTemplate jdbc;
    private final IoProperties io;
    private final String url;
    private final String username;
    private final String password;

    public SparkSourceData(SparkSession spark,
                           JdbcTemplate jdbc,
                           IoProperties io,
                           @Value("${spring.datasource.url}") String url,
                           @Value("${spring.datasource.username}") String username,
                           @Value("${spring.datasource.password}") String password) {
        this.spark = spark;
        this.jdbc = jdbc;
        this.io = io;
        this.url = url;
        this.username = username;
        this.password = password;
    }

    @Override
    public void prepare(RunScope scope) {
        long start = System.nanoTime();
        cache("ledger_entities", jdbcRead("src.entity"));
        cache("ledger_accounts", jdbcRead("src.account"));
        cache("ledger_fx", jdbcRead("src.fx_rate"));
        spark.sql("""
                SELECT trunc(rate_date, 'MM') AS period_month,
                       currency_code,
                       AVG(rate_to_eur)                AS avg_rate,
                       max_by(rate_to_eur, rate_date)  AS close_rate
                FROM ledger_fx
                GROUP BY trunc(rate_date, 'MM'), currency_code""").createOrReplaceTempView("ledger_monthly_rates");

        Dataset<Row> lines = cache("ledger_lines", readJournalLines(scope));
        Dataset<Row> periodLines = scope.period() == null
                ? lines
                : lines.where(lines.col("entry_date").geq(java.sql.Date.valueOf(scope.periodStart())));
        periodLines.createOrReplaceTempView("ledger_period_lines");

        // count() fills every cache now, in this thread: the computation threads then only read them.
        // It also gives Spark the real size of each table. A cache that is not filled yet has no known size,
        // so Spark takes it as very large: it then broadcast the 1M journal lines to join them with the
        // small fx table, and the result had a single partition (one writer for 1M rows).
        spark.table("ledger_entities").count();
        spark.table("ledger_accounts").count();
        spark.table("ledger_fx").count();
        long rows = lines.count();
        log.info(MILESTONE, "Source data cached: {} journal lines for {} in {} s",
                rows, scope.describe(), String.format("%.1f", (System.nanoTime() - start) / 1e9));
    }

    @Override
    public void release() {
        // Unpersist only after the last computation: unpersisting earlier would make Spark read SQL Server again.
        for (String view : CACHED_VIEWS) {
            if (spark.catalog().tableExists(view)) {
                spark.table(view).unpersist(true);
                spark.catalog().dropTempView(view);
            }
        }
        DERIVED_VIEWS.forEach(view -> spark.catalog().dropTempView(view));
    }

    /**
     * Journal lines read in parallel ranges of line_id (partitionColumn). Spark's JDBC source has no bind
     * parameters, so the filter values are written into the query: they are validated before (a YearMonth
     * and an entity code matching [A-Z]{2}\d{2}), never free text.
     */
    private Dataset<Row> readJournalLines(RunScope scope) {
        StringBuilder filter = new StringBuilder();
        if (scope.period() != null) {
            filter.append(" AND l.entry_date < '").append(scope.periodEnd()).append("'");
        }
        if (scope.entity() != null) {
            filter.append(" AND l.entity_id = (SELECT entity_id FROM src.entity WHERE entity_code = '")
                  .append(scope.entity()).append("')");
        }
        Map<String, Object> bounds = jdbc.queryForMap(
                "SELECT MIN(l.line_id) AS low, MAX(l.line_id) AS high FROM src.journal_line l WHERE 1 = 1" + filter);
        String query = "(SELECT l.line_id, l.entry_id, l.entry_date, l.entity_id, l.account_id, l.side,"
                + " l.currency_code, l.amount, l.vat_rate FROM src.journal_line l WHERE 1 = 1" + filter + ") AS lines";

        if (bounds.get("low") == null) {
            return jdbcRead(query);
        }
        return spark.read()
                .format("jdbc")
                .option("url", url)
                .option("user", username)
                .option("password", password)
                .option("dbtable", query)
                .option("fetchsize", io.fetchSize())
                .option("partitionColumn", "line_id")
                .option("lowerBound", ((Number) bounds.get("low")).longValue())
                .option("upperBound", ((Number) bounds.get("high")).longValue() + 1)
                .option("numPartitions", io.readPartitions())
                .load();
    }

    private Dataset<Row> jdbcRead(String tableOrQuery) {
        return spark.read()
                .format("jdbc")
                .option("url", url)
                .option("user", username)
                .option("password", password)
                .option("dbtable", tableOrQuery)
                .option("fetchsize", io.fetchSize())
                .load();
    }

    private static Dataset<Row> cache(String view, Dataset<Row> data) {
        Dataset<Row> cached = data.persist(StorageLevel.MEMORY_AND_DISK());
        cached.createOrReplaceTempView(view);
        return cached;
    }
}
