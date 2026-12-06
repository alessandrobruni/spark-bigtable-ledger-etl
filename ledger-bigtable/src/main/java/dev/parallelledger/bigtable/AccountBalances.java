package dev.parallelledger.bigtable;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import dev.parallelledger.api.RunScope;

/**
 * Monthly balances in EUR per entity and account, written to Bigtable so that the history of one account
 * can be read in milliseconds by key, for example by an API. SQL Server stays the system of record.
 * <p>
 * Row key "IT01#4000#2025-11": entity, account, month. A prefix scan on "IT01#4000#" returns all the months
 * of that account in order. The key never starts with the date: all the writes of a month would then go to
 * the same part of the table (a hotspot on one node).
 */
public class AccountBalances extends BigtableComputation {

    public AccountBalances(SparkSession spark, BigtableTarget target) {
        super(spark, target);
    }

    @Override
    public String name() {
        return "account-balances";
    }

    @Override
    protected Dataset<Row> compute(RunScope scope) {
        return spark.sql(sql("account-balances.sql"));
    }
}
