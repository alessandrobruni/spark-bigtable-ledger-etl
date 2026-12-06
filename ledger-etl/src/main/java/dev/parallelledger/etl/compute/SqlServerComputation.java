package dev.parallelledger.etl.compute;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import dev.parallelledger.api.RunScope;
import dev.parallelledger.etl.io.JdbcOutputWriter;
import dev.parallelledger.etl.io.OutputTable;

/** A computation whose output goes to a SQL Server table, with the write strategy chosen in application.yml. */
public abstract class SqlServerComputation extends SparkComputation {

    private final JdbcOutputWriter writer;

    protected SqlServerComputation(SparkSession spark, JdbcOutputWriter writer) {
        super(spark);
        this.writer = writer;
    }

    /** The output table and how a month is identified in it. */
    protected abstract OutputTable table();

    @Override
    protected final long write(Dataset<Row> rows, RunScope scope) {
        return writer.write(rows, table(), scope);
    }
}
