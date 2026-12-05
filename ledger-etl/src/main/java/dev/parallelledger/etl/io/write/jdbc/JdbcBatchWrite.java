package dev.parallelledger.etl.io.write.jdbc;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import dev.parallelledger.etl.io.IoProperties;
import dev.parallelledger.etl.io.write.WriteMethod;

/** Batched INSERT statements, with ledger.io.write-partitions connections per table. */
@Component
public class JdbcBatchWrite extends SparkJdbcWrite {

    public JdbcBatchWrite(IoProperties io,
                          @Value("${spring.datasource.url}") String url,
                          @Value("${spring.datasource.username}") String username,
                          @Value("${spring.datasource.password}") String password) {
        super(io, url, username, password);
    }

    @Override
    public WriteMethod method() {
        return WriteMethod.JDBC_BATCH;
    }

    @Override
    public int writers() {
        return io.writePartitions();
    }
}
