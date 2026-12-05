package dev.parallelledger.etl.io.write;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import dev.parallelledger.etl.io.IoProperties;

/**
 * The SQL Server driver turns each batch of INSERTs into one bulk load (driver option useBulkCopyForBatchInsert).
 * One connection per table: with several, loads into a table with indexes failed with error 4891
 * ("Insert bulk failed due to a schema change"), because a bulk insert cannot be recompiled while
 * parallel loads change the table's statistics.
 */
@Component
public class DriverBulkCopyWrite extends SparkJdbcWrite {

    public DriverBulkCopyWrite(IoProperties io,
                               @Value("${spring.datasource.url}") String url,
                               @Value("${spring.datasource.username}") String username,
                               @Value("${spring.datasource.password}") String password) {
        super(io, url, username, password);
    }

    @Override
    public WriteMethod method() {
        return WriteMethod.BULK_COPY;
    }

    @Override
    protected String writeUrl(String applicationUrl) {
        return applicationUrl + ";useBulkCopyForBatchInsert=true";
    }

    @Override
    protected int writers() {
        return 1;
    }
}
