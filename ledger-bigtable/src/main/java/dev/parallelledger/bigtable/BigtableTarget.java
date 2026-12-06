package dev.parallelledger.bigtable;

import java.io.IOException;
import java.io.Serializable;

import com.google.cloud.bigtable.admin.v2.BigtableTableAdminSettings;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import com.google.cloud.bigtable.data.v2.stub.metrics.NoopMetricsProvider;

/**
 * The table to write to, as plain values: Spark serializes it and sends it to every write task,
 * where each task builds its own client from it.
 */
public record BigtableTarget(String projectId, String instanceId, String tableId, String emulatorHost)
        implements Serializable {

    /** True when a local emulator is configured: no credentials, plain-text connection. */
    public boolean emulator() {
        return emulatorHost != null && !emulatorHost.isBlank();
    }

    /** Settings for reading and writing rows. */
    public BigtableDataSettings dataSettings() {
        if (!emulator()) {
            // Real Bigtable: credentials come from the environment (Application Default Credentials).
            return BigtableDataSettings.newBuilder().setProjectId(projectId).setInstanceId(instanceId).build();
        }
        return BigtableDataSettings.newBuilderForEmulator(host(), port())
                .setProjectId(projectId)
                .setInstanceId(instanceId)
                // The client exports its own metrics to Cloud Monitoring by default: nothing to send to locally.
                .setMetricsProvider(NoopMetricsProvider.INSTANCE)
                .build();
    }

    /** Settings for creating tables. */
    public BigtableTableAdminSettings adminSettings() throws IOException {
        BigtableTableAdminSettings.Builder builder = emulator()
                ? BigtableTableAdminSettings.newBuilderForEmulator(host(), port())
                : BigtableTableAdminSettings.newBuilder();
        return builder.setProjectId(projectId).setInstanceId(instanceId).build();
    }

    /** Resource name of the instance, as the admin API wants it. */
    String instanceName() {
        return "projects/" + projectId + "/instances/" + instanceId;
    }

    private String host() {
        return emulatorHost.substring(0, emulatorHost.lastIndexOf(':'));
    }

    private int port() {
        return Integer.parseInt(emulatorHost.substring(emulatorHost.lastIndexOf(':') + 1));
    }
}
