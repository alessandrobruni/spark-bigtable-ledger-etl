package dev.parallelledger.etl.io.write.bulkcopy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.Types;
import java.time.LocalDate;
import java.util.List;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** The adapter from Spark rows to the bulk copy API, without SQL Server and without a SparkSession. */
class RowBulkDataTest {

    private final StructType schema = new StructType()
            .add("line_id", DataTypes.LongType)
            .add("entry_date", DataTypes.DateType)
            .add("amount", DataTypes.createDecimalType(19, 4))
            .add("currency_code", DataTypes.StringType)
            .add("vat_rate", DataTypes.createDecimalType(5, 2));

    @Test
    void describesTheColumnsFromTheSparkSchema() {
        RowBulkData data = new RowBulkData(schema, List.<Row>of().iterator());

        assertThat(data.getColumnOrdinals()).containsExactly(1, 2, 3, 4, 5);
        assertThat(data.getColumnName(3)).isEqualTo("amount");
        assertThat(data.getColumnType(1)).isEqualTo(Types.BIGINT);
        assertThat(data.getColumnType(2)).isEqualTo(Types.DATE);
        assertThat(data.getColumnType(3)).isEqualTo(Types.DECIMAL);
        assertThat(data.getPrecision(3)).isEqualTo(19);
        assertThat(data.getScale(3)).isEqualTo(4);
        assertThat(data.getColumnType(4)).isEqualTo(Types.NVARCHAR);
    }

    @Test
    void readsTheRowsOneByOneAndKeepsNulls() {
        Row row = RowFactory.create(7L, LocalDate.of(2025, 11, 30), new BigDecimal("12.3400"), "EUR", null);
        RowBulkData data = new RowBulkData(schema, List.of(row).iterator());

        assertThat(data.next()).isTrue();
        assertThat(data.getRowData())
                .containsExactly(7L, Date.valueOf("2025-11-30"), new BigDecimal("12.3400"), "EUR", null);
        assertThat(data.next()).isFalse();
        assertThat(data.rowsRead()).isEqualTo(1);
    }

    @Test
    void rejectsATypeItCannotWrite() {
        StructType unsupported = new StructType().add("tags", DataTypes.createArrayType(DataTypes.StringType));

        assertThatThrownBy(() -> new RowBulkData(unsupported, List.<Row>of().iterator()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("tags");
    }
}
