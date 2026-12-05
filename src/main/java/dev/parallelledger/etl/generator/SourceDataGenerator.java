package dev.parallelledger.etl.generator;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.temporal.ChronoUnit;
import java.util.Map;

import javax.sql.DataSource;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.stereotype.Service;

import static dev.parallelledger.etl.logging.LogMarkers.MILESTONE;

/**
 * Fills the source tables (schema src) with synthetic data.
 * The data is defined in Spark SQL files under resources/generator and loaded with Spark's JDBC writer.
 */
@Service
public class SourceDataGenerator {

    private static final Logger log = LoggerFactory.getLogger(SourceDataGenerator.class);

    private final SparkSession spark;
    private final DataSource dataSource;
    private final JdbcTemplate jdbc;
    private final GeneratorProperties properties;
    private final String url;
    private final String username;
    private final String password;

    public SourceDataGenerator(SparkSession spark,
                               DataSource dataSource,
                               JdbcTemplate jdbc,
                               GeneratorProperties properties,
                               @Value("${spring.datasource.url}") String url,
                               @Value("${spring.datasource.username}") String username,
                               @Value("${spring.datasource.password}") String password) {
        this.spark = spark;
        this.dataSource = dataSource;
        this.jdbc = jdbc;
        this.properties = properties;
        this.url = url;
        this.username = username;
        this.password = password;
    }

    public void generate() {
        long start = System.nanoTime();
        log.info("Generating source data: entries={}, seed={}, period={}..{}",
                properties.entries(), properties.seed(), properties.startDate(), properties.endDate());

        createSourceTables();

        Dataset<Row> entities = spark.sql(readSql("entities.sql"));
        entities.createOrReplaceTempView("source_entity");
        spark.range(properties.entries()).createOrReplaceTempView("entry_ids");

        load(entities, "src.entity");
        load(spark.sql(readSql("accounts.sql")), "src.account");
        load(spark.sql(readSql("fx-rates.sql"), Map.<String, Object>of(
                "start_date", properties.startDate(),
                "end_date", properties.endDate())), "src.fx_rate");
        load(spark.sql(readSql("journal-lines.sql"), Map.<String, Object>of(
                "seed", properties.seed(),
                "start_date", properties.startDate(),
                "days", ChronoUnit.DAYS.between(properties.startDate(), properties.endDate()) + 1,
                "entity_count", entities.count())), "src.journal_line");

        log.info(MILESTONE, "Source data ready in {} s", secondsSince(start));
    }

    /** Drops and recreates the source tables, so every run starts from empty tables. */
    private void createSourceTables() {
        new ResourceDatabasePopulator(new ClassPathResource("db/source-schema.sql")).execute(dataSource);
    }

    /** Appends a dataset to an existing table with Spark's standard JDBC writer. */
    private void load(Dataset<Row> data, String table) {
        long start = System.nanoTime();
        data.write()
                .format("jdbc")
                .option("url", url)
                .option("user", username)
                .option("password", password)
                .option("dbtable", table)
                .option("batchsize", properties.batchSize())
                // Each partition writes on its own connection: this caps the parallel connections.
                .option("numPartitions", properties.writePartitions())
                .mode(SaveMode.Append)
                .save();
        // Count on the database, not with data.count(): Spark would compute the dataset a second time.
        long rows = jdbc.queryForObject("SELECT COUNT_BIG(*) FROM " + table, Long.class);
        double seconds = (System.nanoTime() - start) / 1e9;
        log.info(MILESTONE, "Loaded {}: {} rows in {} s ({} rows/s)",
                table, rows, String.format("%.1f", seconds), Math.round(rows / seconds));
    }

    private static String readSql(String file) {
        try {
            return new ClassPathResource("generator/" + file).getContentAsString(StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read generator/" + file, e);
        }
    }

    private static String secondsSince(long startNanos) {
        return String.format("%.1f", (System.nanoTime() - startNanos) / 1e9);
    }
}
