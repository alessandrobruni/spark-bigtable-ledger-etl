package dev.parallelledger.etl.io.write.bulkcopy;

import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Set;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.BooleanType;
import org.apache.spark.sql.types.ByteType;
import org.apache.spark.sql.types.CharType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DateType;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.DoubleType;
import org.apache.spark.sql.types.IntegerType;
import org.apache.spark.sql.types.LongType;
import org.apache.spark.sql.types.ShortType;
import org.apache.spark.sql.types.StringType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.TimestampType;
import org.apache.spark.sql.types.VarcharType;

import com.microsoft.sqlserver.jdbc.ISQLServerBulkData;

/**
 * Adapter between Spark and the driver's bulk copy: column names and types come from the Spark schema, values
 * from the rows of one partition. The driver calls {@link #next()} and {@link #getRowData()} from the task's
 * thread only, so the two mutable fields need no synchronization.
 */
final class RowBulkData implements ISQLServerBulkData {

    private final StructType schema;
    private final SqlColumn[] columns;
    private final Iterator<Row> rows;
    private Row current;
    private long rowsRead;

    RowBulkData(StructType schema, Iterator<Row> rows) {
        this.schema = schema;
        this.rows = rows;
        StructField[] fields = schema.fields();
        this.columns = new SqlColumn[fields.length];
        for (int i = 0; i < fields.length; i++) {
            columns[i] = SqlColumn.of(fields[i]);
        }
    }

    @Override
    public Set<Integer> getColumnOrdinals() {
        Set<Integer> ordinals = new LinkedHashSet<>();
        for (int column = 1; column <= columns.length; column++) {
            ordinals.add(column); // the driver counts columns from 1
        }
        return ordinals;
    }

    @Override
    public String getColumnName(int column) {
        return schema.fields()[column - 1].name();
    }

    @Override
    public int getColumnType(int column) {
        return columns[column - 1].type();
    }

    @Override
    public int getPrecision(int column) {
        return columns[column - 1].precision();
    }

    @Override
    public int getScale(int column) {
        return columns[column - 1].scale();
    }

    @Override
    public boolean next() {
        if (!rows.hasNext()) {
            return false;
        }
        current = rows.next();
        rowsRead++;
        return true;
    }

    @Override
    public Object[] getRowData() {
        Object[] values = new Object[columns.length];
        for (int i = 0; i < values.length; i++) {
            values[i] = toJdbc(current.get(i));
        }
        return values;
    }

    long rowsRead() {
        return rowsRead;
    }

    /** Spark returns java.time values when its Java 8 time API is on; the driver wants java.sql values. */
    private static Object toJdbc(Object value) {
        return switch (value) {
            case LocalDate date -> java.sql.Date.valueOf(date);
            case Instant instant -> Timestamp.from(instant);
            case LocalDateTime time -> Timestamp.valueOf(time);
            case null, default -> value;
        };
    }

    /** JDBC type, precision and scale of a Spark column, as the bulk copy API wants them. */
    private record SqlColumn(int type, int precision, int scale) {

        static SqlColumn of(StructField field) {
            DataType type = field.dataType();
            return switch (type) {
                case LongType _ -> new SqlColumn(Types.BIGINT, 19, 0);
                case IntegerType _ -> new SqlColumn(Types.INTEGER, 10, 0);
                case ShortType _ -> new SqlColumn(Types.SMALLINT, 5, 0);
                case ByteType _ -> new SqlColumn(Types.TINYINT, 3, 0);
                case BooleanType _ -> new SqlColumn(Types.BIT, 1, 0);
                case DoubleType _ -> new SqlColumn(Types.DOUBLE, 15, 0);
                case DecimalType decimal -> new SqlColumn(Types.DECIMAL, decimal.precision(), decimal.scale());
                case DateType _ -> new SqlColumn(Types.DATE, 10, 0);
                case TimestampType _ -> new SqlColumn(Types.TIMESTAMP, 27, 7);
                // CharType and VarcharType before StringType, in case they extend it.
                case CharType _, VarcharType _ -> new SqlColumn(Types.NVARCHAR, 4000, 0);
                case StringType _ -> new SqlColumn(Types.NVARCHAR, 4000, 0);
                default -> throw new IllegalArgumentException(
                        "Bulk copy does not support column " + field.name() + " of type " + type);
            };
        }
    }
}
