package com.mercari.solution.module.source;

import com.google.cloud.NoCredentials;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.InstanceConfigId;
import com.google.cloud.spanner.InstanceId;
import com.google.cloud.spanner.InstanceInfo;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.spanner.Statement;
import com.mercari.solution.MPipeline;
import com.mercari.solution.config.Config;
import com.mercari.solution.module.IllegalModuleException;
import com.mercari.solution.module.MCollection;
import com.mercari.solution.module.MElement;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.values.PCollection;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.SpannerEmulatorContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Integration test of the spanner source {@code changeDataCapture} mode against the Cloud Spanner emulator.
 * The changes are written over long enough for the emulator to split and merge partitions (it does so about
 * every 20 seconds), so the bounded read is tested across both.
 */
@Testcontainers
public class SpannerChangeStreamIT {

    private static final String PROJECT = "test-project";
    private static final String INSTANCE = "test-instance";
    private static final String DATABASE = "testdb";
    private static final String REPLICA = "replicadb";
    private static final String METADATA_PROJECT = "metadata-project";
    private static final String METADATA_INSTANCE = "metadata-instance";
    private static final String METADATA_DATABASE = "metadatadb";
    private static final String CUSTOMERS = "CREATE TABLE Customers ( customerId INT64 NOT NULL, name STRING(64) ) PRIMARY KEY (customerId)";
    private static final String ORDERS = "CREATE TABLE Orders ( customerId INT64 NOT NULL, orderId INT64 NOT NULL, item STRING(64) ) "
            + "PRIMARY KEY (customerId, orderId), INTERLEAVE IN PARENT Customers ON DELETE CASCADE";
    private static final long WRITE_MILLIS = 50_000L;

    @Container
    private static final SpannerEmulatorContainer emulator = new SpannerEmulatorContainer(
            DockerImageName.parse("gcr.io/cloud-spanner-emulator/emulator:latest"));

    /** The n-th commit writes seq = n. A delete of the row k0 follows the last one. */
    private static final List<Timestamp> commits = new ArrayList<>();
    private static Timestamp deletedAt;
    /** The commits of customers with their orders: two of inserts, then one of deletes. */
    private static final List<Timestamp> orders = new ArrayList<>();

    @BeforeAll
    static void setup() throws Exception {
        System.setProperty("SPANNER_EMULATOR_HOST", emulator.getEmulatorGrpcEndpoint());
        try(final Spanner spanner = SpannerOptions.newBuilder()
                .setProjectId(PROJECT)
                .setEmulatorHost(emulator.getEmulatorGrpcEndpoint())
                .setCredentials(NoCredentials.getInstance())
                .build()
                .getService()) {

            spanner.getInstanceAdminClient()
                    .createInstance(InstanceInfo.newBuilder(InstanceId.of(PROJECT, INSTANCE))
                            .setInstanceConfigId(InstanceConfigId.of(PROJECT, "emulator-config"))
                            .setDisplayName("integration-test")
                            .setNodeCount(1)
                            .build())
                    .get(60, TimeUnit.SECONDS);
            spanner.getDatabaseAdminClient()
                    .createDatabase(INSTANCE, DATABASE, List.of(
                            "CREATE TABLE T ( id STRING(64) NOT NULL, seq INT64, note STRING(64) ) PRIMARY KEY (id)",
                            "CREATE CHANGE STREAM TStream FOR T OPTIONS (value_capture_type = 'NEW_ROW')",
                            CUSTOMERS, ORDERS,
                            "CREATE CHANGE STREAM OrderStream FOR Customers, Orders OPTIONS (value_capture_type = 'NEW_ROW')"))
                    .get(60, TimeUnit.SECONDS);
            spanner.getDatabaseAdminClient()
                    .createDatabase(INSTANCE, REPLICA, List.of(
                            "CREATE TABLE T ( id STRING(64) NOT NULL, seq INT64, note STRING(64) ) PRIMARY KEY (id)",
                            CUSTOMERS, ORDERS))
                    .get(60, TimeUnit.SECONDS);

            final DatabaseClient client = spanner.getDatabaseClient(DatabaseId.of(PROJECT, INSTANCE, DATABASE));
            final long until = System.currentTimeMillis() + WRITE_MILLIS;
            while(System.currentTimeMillis() < until) {
                final Mutation.WriteBuilder mutation = Mutation.newInsertOrUpdateBuilder("T")
                        .set("id").to("k" + commits.size() % 20)
                        .set("seq").to(commits.size());
                if(commits.size() < 20) {
                    // a column that the later changes of the row do not touch
                    mutation.set("note").to("note" + commits.size());
                }
                commits.add(client.write(List.of(mutation.build())));
                Thread.sleep(100);
            }
            orders.add(writeCustomers(client, 0, 50));
            orders.add(writeCustomers(client, 50, 100));
            // a parent that has children in the replica as well, if it was replicated up to here
            orders.add(client.write(List.of(
                    Mutation.delete("Customers", Key.of(1L)),
                    Mutation.delete("Orders", Key.of(2L, 0L)))));
            deletedAt = client.write(List.of(Mutation.delete("T", Key.of("k0"))));
        }
        try(final Spanner spanner = SpannerOptions.newBuilder()
                .setProjectId(METADATA_PROJECT)
                .setEmulatorHost(emulator.getEmulatorGrpcEndpoint())
                .setCredentials(NoCredentials.getInstance())
                .build()
                .getService()) {

            spanner.getInstanceAdminClient()
                    .createInstance(InstanceInfo.newBuilder(InstanceId.of(METADATA_PROJECT, METADATA_INSTANCE))
                            .setInstanceConfigId(InstanceConfigId.of(METADATA_PROJECT, "emulator-config"))
                            .setDisplayName("integration-test")
                            .setNodeCount(1)
                            .build())
                    .get(60, TimeUnit.SECONDS);
            spanner.getDatabaseAdminClient()
                    .createDatabase(METADATA_INSTANCE, METADATA_DATABASE, List.of())
                    .get(60, TimeUnit.SECONDS);
        }
    }

    private static Timestamp writeCustomers(final DatabaseClient client, final int from, final int until) {
        final List<Mutation> mutations = new ArrayList<>();
        for(int i = from; i < until; i++) {
            mutations.add(Mutation.newInsertBuilder("Customers").set("customerId").to(i).set("name").to("c" + i).build());
            for(int j = 0; j < 3; j++) {
                mutations.add(Mutation.newInsertBuilder("Orders")
                        .set("customerId").to(i).set("orderId").to(j).set("item").to("i" + j).build());
            }
        }
        return client.write(mutations);
    }

    @AfterAll
    static void cleanup() {
        System.clearProperty("SPANNER_EMULATOR_HOST");
    }

    private static TestPipeline createPipeline() {
        return TestPipeline.create().enableAbandonedNodeEnforcement(false);
    }

    private static String config(final String changeStreamName, final String changeStreamFields, final String cdcFields) {
        return """
                {
                  "sources": [
                    {
                      "name": "changes",
                      "module": "spanner",
                      "parameters": {
                        "mode": "changeDataCapture",
                        "projectId": "%s",
                        "instanceId": "%s",
                        "databaseId": "%s",
                        "emulator": true,
                        "changeStream": { "changeStreamName": "%s", %s }
                      }
                    }
                  ],
                  "transforms": [
                    {
                      "name": "normalize",
                      "module": "cdc",
                      "inputs": ["changes"],
                      "parameters": { "format": "spanner" %s }
                    }
                  ]
                }
                """.formatted(PROJECT, INSTANCE, DATABASE, changeStreamName, changeStreamFields, cdcFields);
    }

    private static String sequenceOf(final MElement change) {
        return change.getAsString("after").replaceAll(".*\"seq\":\"?([0-9]+).*", "$1");
    }

    private static void assertSequences(final PCollection<MElement> changes, final int from, final int until) {
        PAssert.that(changes).satisfies(elements -> {
            final List<Integer> actual = new ArrayList<>();
            for(final MElement element : elements) {
                actual.add(Integer.parseInt(sequenceOf(element)));
            }
            final List<Integer> expected = new ArrayList<>();
            for(int i = from; i < until; i++) {
                expected.add(i);
            }
            Assertions.assertEquals(expected, actual.stream().sorted().toList());
            return null;
        });
    }

    /** Consecutive half-open ranges whose boundary is a commit timestamp: each change is in exactly one of them. */
    @Test
    public void testBoundedReadOfConsecutiveRanges() throws Exception {
        final int[] boundaries = {3, commits.size() / 2, commits.size() - 3};
        for(final String slice : List.of("1h", "PT7S", "500ms")) {
            for(int i = 0; i < 2; i++) {
                final TestPipeline pipeline = createPipeline();
                final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(config("TStream", """
                        "bounded": true, "inclusiveStartAt": "%s", "exclusiveEndAt": "%s", "sliceDuration": "%s"
                        """.formatted(commits.get(boundaries[i]), commits.get(boundaries[i + 1]), slice), "")));
                Assertions.assertEquals(PCollection.IsBounded.BOUNDED, outputs.get("normalize").isBounded());
                assertSequences(outputs.get("normalize").getCollection(), boundaries[i], boundaries[i + 1]);
                pipeline.run().waitUntilFinish();
            }
        }
    }

    /** The changes come in no order: the cdc transform still keeps the last one of each key. */
    @Test
    public void testBoundedReadAccumulated() throws Exception {
        final int last = commits.size() - 1;
        final TestPipeline pipeline = createPipeline();
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(config("TStream", """
                "bounded": true, "inclusiveStartAt": "%s", "inclusiveEndAt": "%s", "sliceDuration": "5s"
                """.formatted(commits.getFirst(), commits.get(last)), ", \"accumulate\": true")));
        assertSequences(outputs.get("normalize").getCollection(), last - 19, last + 1);
        pipeline.run().waitUntilFinish();
    }

    /** The example config (spanner-changestream-range-to-spanner.yaml): the replica ends as the source. */
    @Test
    public void testBoundedReadToReplica() throws Exception {
        final String source = config("TStream", """
                "bounded": true, "inclusiveStartAt": "%s", "inclusiveEndAt": "%s", "sliceDuration": "5s"
                """.formatted(commits.getFirst(), deletedAt), ", \"accumulate\": true").strip();
        final TestPipeline pipeline = createPipeline();
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(
                source.substring(0, source.length() - 1) + """
                  , "sinks": [
                    {
                      "name": "to_replica",
                      "module": "spanner",
                      "inputs": ["normalize"],
                      "parameters": {
                        "projectId": "%s", "instanceId": "%s", "databaseId": "%s",
                        "table": "${table}", "cdc": true, "emulator": true
                      }
                    }
                  ]
                }
                """.formatted(PROJECT, INSTANCE, REPLICA)));
        // what system.state needs to wait on the sink
        Assertions.assertEquals(PCollection.IsBounded.BOUNDED, outputs.get("to_replica").isBounded());
        pipeline.run().waitUntilFinish();

        final List<String> rows = rows(DATABASE);
        Assertions.assertEquals(19, rows.size());
        Assertions.assertTrue(rows.getFirst().endsWith(":note1"), rows.toString());
        Assertions.assertEquals(rows, rows(REPLICA));
    }

    /**
     * Interleaved tables, as the documentation advises: the sink of the child table waits on that of the parent.
     * The second range deletes a customer whose orders are in the replica, which its table cascades.
     */
    @Test
    public void testBoundedReadToReplicaOfInterleavedTables() throws Exception {
        final Timestamp[][] ranges = {{orders.get(0), orders.get(1)}, {orders.get(2), orders.get(2)}};
        for(final Timestamp[] range : ranges) {
            final TestPipeline pipeline = createPipeline();
            final String source = config("OrderStream", """
                    "bounded": true, "inclusiveStartAt": "%s", "inclusiveEndAt": "%s"
                    """.formatted(range[0], range[1]), ", \"accumulate\": true").strip();
            final int transformsEnd = source.lastIndexOf(']');
            MPipeline.apply(pipeline, Config.load(source.substring(0, transformsEnd)
                    + "," + tableFilter("Customers") + "," + tableFilter("Orders") + """
                      ],
                      "sinks": [ %s, %s ]
                    }
                    """.formatted(replicaSink("Customers", ""), replicaSink("Orders", "\"waits\": [\"to_Customers\"],"))));
            pipeline.run().waitUntilFinish();
        }
        final String query = "SELECT c.customerId, (SELECT COUNT(*) FROM Orders o WHERE o.customerId = c.customerId), c.name FROM Customers c ORDER BY 1";
        final List<String> rows = rows(DATABASE, query);
        Assertions.assertEquals(99, rows.size());
        Assertions.assertEquals(rows, rows(REPLICA, query));
    }

    private static String tableFilter(final String table) {
        return """
                {
                  "name": "only_%s",
                  "module": "select",
                  "inputs": ["normalize"],
                  "parameters": { "filter": { "key": "table", "op": "=", "value": "%s" } }
                }
                """.formatted(table, table);
    }

    private static String replicaSink(final String table, final String fields) {
        return """
                {
                  "name": "to_%s",
                  "module": "spanner",
                  "inputs": ["only_%s"],
                  %s
                  "parameters": {
                    "projectId": "%s", "instanceId": "%s", "databaseId": "%s",
                    "table": "%s", "cdc": true, "emulator": true
                  }
                }
                """.formatted(table, table, fields, PROJECT, INSTANCE, REPLICA, table);
    }

    private static List<String> rows(final String database) {
        return rows(database, "SELECT id, seq, note FROM T ORDER BY id");
    }

    private static List<String> rows(final String database, final String query) {
        final List<String> rows = new ArrayList<>();
        try(final Spanner spanner = SpannerOptions.newBuilder()
                .setProjectId(PROJECT)
                .setEmulatorHost(emulator.getEmulatorGrpcEndpoint())
                .setCredentials(NoCredentials.getInstance())
                .build()
                .getService();
            final ResultSet resultSet = spanner.getDatabaseClient(DatabaseId.of(PROJECT, INSTANCE, database))
                    .singleUse()
                    .executeQuery(Statement.of(query))) {

            while(resultSet.next()) {
                rows.add(resultSet.getValue(0).getAsString() + ":" + resultSet.getLong(1) + ":" + resultSet.getString(2));
            }
        }
        return rows;
    }

    /** The unbounded read, up to a commit that is over. Its metadata database is only in the other project. */
    @Test
    public void testUnboundedReadWithMetadataProject() throws Exception {
        final TestPipeline pipeline = createPipeline();
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(config("TStream", """
                "metadataProjectId": "%s", "metadataInstance": "%s", "metadataDatabase": "%s",
                "inclusiveStartAt": "%s", "inclusiveEndAt": "%s"
                """.formatted(METADATA_PROJECT, METADATA_INSTANCE, METADATA_DATABASE, commits.get(0), commits.get(39)), "")));
        Assertions.assertEquals(PCollection.IsBounded.UNBOUNDED, outputs.get("normalize").isBounded());
        assertSequences(outputs.get("normalize").getCollection(), 0, 40);
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void testBoundedReadBeforeRetentionFails() throws Exception {
        final TestPipeline pipeline = createPipeline();
        MPipeline.apply(pipeline, Config.load(config("TStream", """
                "bounded": true, "inclusiveStartAt": "2020-01-01T00:00:00Z", "exclusiveEndAt": "2020-01-01T01:00:00Z"
                """, "")));
        final RuntimeException e = Assertions.assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish());
        Assertions.assertTrue(e.getMessage().contains("too far in the past"), e.getMessage());
    }

    /** The view mode, with the mode where the documentation has it: one element with the rows by their key. */
    @Test
    public void testViewMode() throws Exception {
        final TestPipeline pipeline = createPipeline();
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load("""
                {
                  "sources": [
                    {
                      "name": "lookup",
                      "module": "spanner",
                      "parameters": {
                        "mode": "view",
                        "projectId": "%s", "instanceId": "%s", "databaseId": "%s", "emulator": true,
                        "query": "SELECT id, note FROM T WHERE id IN ('k1', 'k2')",
                        "view": { "keyField": "id" }
                      }
                    }
                  ]
                }
                """.formatted(PROJECT, INSTANCE, DATABASE)));
        PAssert.thatSingleton(outputs.get("lookup").getCollection()).satisfies(element -> {
            Assertions.assertEquals(
                    Map.of("k1", "note1", "k2", "note2"),
                    element.asPrimitiveMap().entrySet().stream().collect(java.util.stream.Collectors.toMap(
                            Map.Entry::getKey, e -> ((Map<?, ?>) e.getValue()).get("note").toString())));
            return null;
        });
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void testBoundedReadOfUnknownChangeStreamThrows() throws Exception {
        final Config config = Config.load(config("NoStream", """
                "bounded": true, "inclusiveStartAt": "%s"
                """.formatted(commits.getFirst()), ""));
        final IllegalModuleException e = Assertions.assertThrows(
                IllegalModuleException.class, () -> MPipeline.apply(createPipeline(), config));
        Assertions.assertTrue(e.getMessage().contains("found no change stream: NoStream"), e.getMessage());
    }

    /** The unbounded read, with the mode where the documentation has it: in the parameters. */
    @Test
    public void testUnboundedReadUntilEnd() throws Exception {
        final TestPipeline pipeline = createPipeline();
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(config("TStream", """
                "inclusiveStartAt": "%s", "inclusiveEndAt": "%s"
                """.formatted(commits.get(3), commits.get(9)), "")));
        Assertions.assertEquals(PCollection.IsBounded.UNBOUNDED, outputs.get("normalize").isBounded());
        assertSequences(outputs.get("normalize").getCollection(), 3, 10);
        pipeline.run().waitUntilFinish();
    }

}
