package dev.parallelledger.etl.compute;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.springframework.stereotype.Component;

import dev.parallelledger.api.RunScope;
import dev.parallelledger.etl.io.JdbcOutputWriter;
import dev.parallelledger.etl.io.OutputTable;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;

/** Cumulative assets, liabilities and equity at each month end. */
@Component
public class BalanceSheet extends SqlServerComputation {

    private static final OutputTable TABLE =
            new OutputTable("out.balance_sheet", "period_end", scope -> scope.period().atEndOfMonth());

    public BalanceSheet(SparkSession spark, JdbcOutputWriter writer) {
        super(spark, writer);
    }

    @Override
    public String name() {
        return "balance-sheet";
    }

    @Override
    public int weight() {
        return 3;   // running totals over the whole history, not just the period
    }

    @Override
    protected OutputTable table() {
        return TABLE;
    }

    @Override
    protected Dataset<Row> compute(RunScope scope) {
        Dataset<Row> rows = spark.sql(sql("balance-sheet.sql"));
        // The running totals need all history up to the period; only the period's month end is written.
        return scope.period() == null
                ? rows
                : rows.where(col("period_end").equalTo(lit(java.sql.Date.valueOf(scope.period().atEndOfMonth()))));
    }
}
