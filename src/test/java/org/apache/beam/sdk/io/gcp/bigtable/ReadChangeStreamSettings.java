package org.apache.beam.sdk.io.gcp.bigtable;

/**
 * Test helper to read the settings of a {@link BigtableIO.ReadChangeStream}.
 * Its getters are package-private, so this helper is placed in the same package (test scope only).
 */
public class ReadChangeStreamSettings {

    public static String tableId(final BigtableIO.ReadChangeStream read) {
        return read.getTableId();
    }

    public static String appProfileId(final BigtableIO.ReadChangeStream read) {
        return read.getBigtableConfig().getAppProfileId().get();
    }

    public static String metadataProjectId(final BigtableIO.ReadChangeStream read) {
        return read.getMetadataTableBigtableConfig().getProjectId().get();
    }

    public static String metadataInstanceId(final BigtableIO.ReadChangeStream read) {
        return read.getMetadataTableBigtableConfig().getInstanceId().get();
    }

    public static String metadataTableId(final BigtableIO.ReadChangeStream read) {
        return read.getMetadataTableId();
    }

}
