package dev.parallelledger.etl.compute;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.springframework.stereotype.Component;

import dev.parallelledger.api.RunScope;
import dev.parallelledger.etl.io.JdbcOutputWriter;
import dev.parallelledger.etl.io.OutputTable;

/** Revenue, expenses and net income per month and entity. */
@Component
public class IncomeStatement extends SqlServerComputation {

    private static final OutputTable TABLE = new OutputTable("out.income_statement", "period_month", RunScope::periodStart);

    public IncomeStatement(SparkSession spark, JdbcOutputWriter writer) {
        super(spark, writer);
    }

    @Override
    public String name() {
        return "income-statement";
    }

    @Override
    protected OutputTable table() {
        return TABLE;
    }

    @Override
    protected Dataset<Row> compute(RunScope scope) {
        return spark.sql(sql("income-statement.sql"));
    }
}
