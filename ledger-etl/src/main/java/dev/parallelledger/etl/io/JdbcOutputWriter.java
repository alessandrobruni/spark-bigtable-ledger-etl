package dev.parallelledger.etl.io;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import javax.sql.DataSource;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import dev.parallelledger.api.RunScope;
import dev.parallelledger.etl.io.write.TableWriter;

/**
 * Writes computation results to SQL Server. The rows go through the {@link TableWriter}, so the write method
 * (batched INSERTs or bulk copy) is the one chosen in application.yml.
 * <ul>
 *   <li>Whole table (FULL, all entities): TRUNCATE, then append directly to the table.</li>
 *   <li>A slice (UPDATE month and/or one entity): append to a staging table, then delete the old slice
 *       and insert the new one in a single transaction, so readers never see a half-replaced month.</li>
 * </ul>
 * Table names come from code, never from user input; filter values are bind parameters.
 */
@Component
public class JdbcOutputWriter {

    private final DataSource dataSource;
    private final JdbcTemplate jdbc;
    private final TableWriter tableWriter;

    public JdbcOutputWriter(DataSource dataSource, JdbcTemplate jdbc, TableWriter tableWriter) {
        this.dataSource = dataSource;
        this.jdbc = jdbc;
        this.tableWriter = tableWriter;
    }

    /** Writes the rows and returns how many rows the target table received. */
    public long write(Dataset<Row> rows, OutputTable table, RunScope scope) {
        boolean wholeTable = scope.period() == null && scope.entity() == null;
        if (wholeTable) {
            jdbc.execute("TRUNCATE TABLE " + table.name());
            tableWriter.append(rows, table.name());
            Long count = jdbc.queryForObject("SELECT COUNT_BIG(*) FROM " + table.name(), Long.class);
            return count == null ? 0 : count;
        }
        String staging = table.name() + "_staging";
        // Same columns as the target, no indexes: created once, emptied before and after each use.
        jdbc.execute("IF OBJECT_ID('" + staging + "', 'U') IS NULL SELECT TOP 0 * INTO " + staging + " FROM " + table.name());
        jdbc.execute("TRUNCATE TABLE " + staging);
        tableWriter.append(rows, staging);
        long inserted = replaceSlice(table, staging, scope);
        jdbc.execute("TRUNCATE TABLE " + staging);
        return inserted;
    }

    private long replaceSlice(OutputTable table, String staging, RunScope scope) {
        StringBuilder where = new StringBuilder("1 = 1");
        List<Object> args = new ArrayList<>();
        if (scope.period() != null) {
            where.append(" AND ").append(table.periodColumn()).append(" = ?");
            args.add(table.periodValue().apply(scope));
        }
        if (scope.entity() != null) {
            where.append(" AND entity_id = (SELECT entity_id FROM src.entity WHERE entity_code = ?)");
            args.add(scope.entity());
        }
        try (Connection connection = dataSource.getConnection()) {
            boolean autoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try (PreparedStatement delete = connection.prepareStatement("DELETE FROM " + table.name() + " WHERE " + where);
                 Statement insert = connection.createStatement()) {
                for (int i = 0; i < args.size(); i++) {
                    delete.setObject(i + 1, args.get(i));
                }
                delete.executeUpdate();
                int inserted = insert.executeUpdate("INSERT INTO " + table.name() + " WITH (TABLOCK) SELECT * FROM " + staging);
                connection.commit();
                return inserted;
            } catch (SQLException e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(autoCommit);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Replacing " + scope.describe() + " in " + table.name() + " failed", e);
        }
    }
}
