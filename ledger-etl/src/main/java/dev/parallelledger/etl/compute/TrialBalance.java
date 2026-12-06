package dev.parallelledger.etl.compute;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.springframework.stereotype.Component;

import dev.parallelledger.api.RunScope;
import dev.parallelledger.etl.io.JdbcOutputWriter;
import dev.parallelledger.etl.io.OutputTable;

/** Debit and credit totals per month, entity and account. */
@Component
public class TrialBalance extends SqlServerComputation {

    private static final OutputTable TABLE = new OutputTable("out.trial_balance", "period_month", RunScope::periodStart);

    public TrialBalance(SparkSession spark, JdbcOutputWriter writer) {
        super(spark, writer);
    }

    @Override
    public String name() {
        return "trial-balance";
    }

    @Override
    public int weight() {
        return 2;   // grouped by account: more output rows than the other monthly computations
    }

    @Override
    protected OutputTable table() {
        return TABLE;
    }

    @Override
    protected Dataset<Row> compute(RunScope scope) {
        return spark.sql(sql("trial-balance.sql"));
    }
}
