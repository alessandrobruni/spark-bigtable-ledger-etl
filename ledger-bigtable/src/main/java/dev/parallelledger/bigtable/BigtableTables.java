package dev.parallelledger.bigtable;

import static dev.parallelledger.api.logging.LogMarkers.MILESTONE;

import java.io.IOException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.api.gax.rpc.AlreadyExistsException;
import com.google.api.gax.rpc.UnavailableException;
import com.google.bigtable.admin.v2.ColumnFamily;
import com.google.bigtable.admin.v2.CreateTableRequest;
import com.google.bigtable.admin.v2.GcRule;
import com.google.bigtable.admin.v2.Table;
import com.google.cloud.bigtable.admin.v2.BigtableTableAdminClient;

/**
 * Creates the serving table when the application starts, if it does not exist yet (idempotent, like the
 * output schema in SQL Server). One column family, "b", that keeps one version of each cell: rerunning the
 * job writes the same keys again and the new values replace the old ones.
 */
public class BigtableTables {

    /** The only column family: the columns of the computation's output become its qualifiers. */
    public static final String FAMILY = "b";

    private static final Logger log = LoggerFactory.getLogger(BigtableTables.class);

    public BigtableTables(BigtableTarget target) throws IOException {
        CreateTableRequest request = CreateTableRequest.newBuilder()
                .setParent(target.instanceName())
                .setTableId(target.tableId())
                .setTable(Table.newBuilder()
                        .putColumnFamilies(FAMILY, ColumnFamily.newBuilder()
                                .setGcRule(GcRule.newBuilder().setMaxNumVersions(1))
                                .build()))
                .build();
        try (BigtableTableAdminClient admin = BigtableTableAdminClient.create(target.adminSettings())) {
            admin.getBaseClient().createTable(request);
            log.info(MILESTONE, "Bigtable table {} created{}", target.tableId(), target.emulator() ? " (emulator)" : "");
        } catch (AlreadyExistsException e) {
            log.info("Bigtable table {} already exists", target.tableId());
        } catch (UnavailableException e) {
            // Fail at startup with a message that says what to do, not only a gRPC stack trace.
            throw new IllegalStateException(target.emulator()
                    ? "Bigtable emulator not reachable at " + target.emulatorHost()
                            + ". Start it with: docker compose --profile bigtable up -d"
                    : "Bigtable not reachable for project " + target.projectId() + ", instance " + target.instanceId(), e);
        }
    }
}
