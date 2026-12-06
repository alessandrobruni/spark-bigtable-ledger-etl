package dev.parallelledger.bigtable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Query;
import com.google.cloud.bigtable.data.v2.models.Row;
import com.google.cloud.bigtable.data.v2.models.RowCell;
import com.google.cloud.bigtable.data.v2.models.TableId;

/**
 * Reads the balance history of one account from the serving table. Thanks to the row key design
 * (entity#account#month) it is one prefix scan, and the months come back already in order.
 */
public class BalanceLookup {

    private final BigtableTarget target;

    public BalanceLookup(BigtableTarget target) {
        this.target = target;
    }

    /** One line per month: the row key, then each cell as name=value. */
    public List<String> history(String entity, String account) throws IOException {
        Query query = Query.create(TableId.of(target.tableId()))
                .prefix(entity + "#" + account + "#")
                // Old versions stay until Bigtable's garbage collection removes them: read only the latest.
                .filter(Filters.FILTERS.limit().cellsPerColumn(1));
        List<String> lines = new ArrayList<>();
        try (BigtableDataClient client = BigtableDataClient.create(target.dataSettings())) {
            for (Row row : client.readRows(query)) {
                StringBuilder line = new StringBuilder(row.getKey().toStringUtf8());
                for (RowCell cell : row.getCells()) {
                    line.append("   ").append(cell.getQualifier().toStringUtf8())
                            .append('=').append(cell.getValue().toStringUtf8());
                }
                lines.add(line.toString());
            }
        }
        return lines;
    }
}
