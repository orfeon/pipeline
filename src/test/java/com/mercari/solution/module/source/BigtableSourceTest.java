package com.mercari.solution.module.source;

import com.google.cloud.bigtable.data.v2.models.ChangeStreamMutation;
import com.google.cloud.bigtable.data.v2.models.ChangeStreamMutationFactory;
import com.google.gson.Gson;
import com.google.protobuf.ByteString;
import com.mercari.solution.config.Config;
import com.mercari.solution.module.DataType;
import com.mercari.solution.module.MCollectionTuple;
import com.mercari.solution.module.MElement;
import com.mercari.solution.module.MErrorHandler;
import com.mercari.solution.module.Schema;
import com.mercari.solution.module.Source;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.extensions.protobuf.ByteStringCoder;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableIO;
import org.apache.beam.sdk.io.gcp.bigtable.ReadChangeStreamSettings;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.TreeSet;

/**
 * Tests for the change stream mode of the bigtable source, without a Bigtable: the settings that Beam's
 * connector is given, and the step that turns what it reads into elements. (The connector opens its clients
 * while a pipeline is assembled, so the mode as a whole can not be assembled here.) The batch mode is covered
 * by {@code BigtableIT}.
 */
public class BigtableSourceTest {

    private static final String PARAMETERS = """
            {
              "projectId": "myproject",
              "instanceId": "myinstance",
              "tableId": "mytable" %s,
              "changeStream": { "changeStreamName": "mystream" %s }
            }
            """;

    private static BigtableSource.Parameters parameters(final String fields, final String changeStreamFields) {
        final BigtableSource.Parameters parameters = new Gson()
                .fromJson(PARAMETERS.formatted(fields, changeStreamFields), BigtableSource.Parameters.class);
        parameters.setDefaults();
        return parameters;
    }

    /**
     * The app profile and the settings of the metadata table are optional. Beam's own metadata table has to be used
     * unless another one is named: with the table that is read, Beam would change its column families and read back
     * its own writes.
     */
    @Test
    public void testChangeStreamDefaults() {
        final BigtableIO.ReadChangeStream read = BigtableSource.createReadChangeStreams(parameters("", ""));

        Assertions.assertEquals("mytable", ReadChangeStreamSettings.tableId(read));
        Assertions.assertEquals("default", ReadChangeStreamSettings.appProfileId(read));
        Assertions.assertEquals("myproject", ReadChangeStreamSettings.metadataProjectId(read));
        Assertions.assertEquals("myinstance", ReadChangeStreamSettings.metadataInstanceId(read));
        Assertions.assertNull(ReadChangeStreamSettings.metadataTableId(read));
    }

    @Test
    public void testChangeStreamParameters() {
        final BigtableIO.ReadChangeStream read = BigtableSource.createReadChangeStreams(parameters(
                ", \"appProfileId\": \"myprofile\"",
                ", \"metadataProjectId\": \"p\", \"metadataInstanceId\": \"i\", \"metadataTableId\": \"t\""));

        Assertions.assertEquals("myprofile", ReadChangeStreamSettings.appProfileId(read));
        Assertions.assertEquals("p", ReadChangeStreamSettings.metadataProjectId(read));
        Assertions.assertEquals("i", ReadChangeStreamSettings.metadataInstanceId(read));
        Assertions.assertEquals("t", ReadChangeStreamSettings.metadataTableId(read));
    }

    /**
     * The elements and the schema that the next modules see are those of a change record, without a schema in
     * the config. The elements pass the coder of that schema.
     */
    @Test
    public void testChangeStreamOutput() throws Exception {
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Config config = Config.load("""
                {
                  "sources": [
                    { "name": "changes", "module": "bigtable", "mode": "changeDataCapture", "parameters": %s }
                  ]
                }
                """.formatted(PARAMETERS.formatted("", "")));
        final BigtableSource source = (BigtableSource) Source.create(
                config.getSources().getFirst(), pipeline.getOptions(), List.of(), MErrorHandler.empty());

        final ChangeStreamMutation mutation = ChangeStreamMutationFactory.createUserMutation(
                ByteString.copyFromUtf8("rk"), "cluster1", Instant.parse("2024-01-01T00:00:00Z"), 7,
                "token1", Instant.parse("2024-01-01T00:00:01Z"),
                "cf", ByteString.copyFromUtf8("q"), 1000L, ByteString.copyFromUtf8("v"),
                "cfDel",
                "cfCells", ByteString.copyFromUtf8("qc"), 0L, 2000L);
        final PCollection<KV<ByteString, ChangeStreamMutation>> mutations = pipeline
                .apply(Create
                        .of(KV.of(mutation.getRowKey(), mutation))
                        .withCoder(KvCoder.of(ByteStringCoder.of(), SerializableCoder.of(ChangeStreamMutation.class))));

        final MCollectionTuple outputs = source.convertChangeStream(mutations, parameters("", ""), MErrorHandler.empty());

        final Schema schema = outputs.getSingleSchema();
        Assertions.assertEquals(DataType.AVRO, schema.getType());
        for(final String field : List.of("rowKey", "modType", "isGC", "commitTimestamp", "columnFamily", "column", "value")) {
            Assertions.assertTrue(schema.hasField(field), field);
        }

        PAssert.that(outputs.getSinglePCollection()).satisfies(elements -> {
            final TreeSet<String> changes = new TreeSet<>();
            for(final MElement element : elements) {
                Assertions.assertEquals("mytable", element.getAsString("sourceTable"));
                Assertions.assertEquals("myinstance", element.getAsString("sourceInstance"));
                changes.add(element.getAsString("columnFamily") + " " + element.getAsString("modType"));
            }
            Assertions.assertEquals(List.of("cf SET_CELL", "cfCells DELETE_CELLS", "cfDel DELETE_FAMILY"), List.copyOf(changes));
            return null;
        });
        pipeline.run();
    }

}
