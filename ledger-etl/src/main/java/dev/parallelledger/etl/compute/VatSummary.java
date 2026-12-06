package dev.parallelledger.etl.compute;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.springframework.stereotype.Component;

import dev.parallelledger.api.RunScope;
import dev.parallelledger.etl.io.JdbcOutputWriter;
import dev.parallelledger.etl.io.OutputTable;

/** VAT collected on sales and paid on purchases, per month, entity and rate. */
@Component
public class VatSummary extends SqlServerComputation {

    private static final OutputTable TABLE = new OutputTable("out.vat_summary", "period_month", RunScope::periodStart);

    public VatSummary(SparkSession spark, JdbcOutputWriter writer) {
        super(spark, writer);
    }

    @Override
    public String name() {
        return "vat-summary";
    }

    @Override
    protected OutputTable table() {
        return TABLE;
    }

    @Override
    protected Dataset<Row> compute(RunScope scope) {
        return spark.sql(sql("vat-summary.sql"));
    }
}
