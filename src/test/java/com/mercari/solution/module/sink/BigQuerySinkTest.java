package com.mercari.solution.module.sink;

import com.google.api.services.bigquery.model.TableRow;
import com.mercari.solution.MPipeline;
import com.mercari.solution.config.Config;
import com.mercari.solution.module.IllegalModuleException;
import com.mercari.solution.module.MCollection;
import com.mercari.solution.module.MElement;
import com.mercari.solution.module.Schema;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryOptions;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

/**
 * Construction-time (pipeline graph) tests for the bigquery sink module.
 * The pipelines are only applied, never run, so no BigQuery service is needed.
 */
public class BigQuerySinkTest {

    private static final BigQueryIO.Write.CreateDisposition CREATE_IF_NEEDED =
            BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED;

    private static final String CREATE_SOURCE_JSON = """
            {
              "name": "create",
              "module": "create",
              "outputType": "AVRO",
              "parameters": {
                "type": "element",
                "elements": [
                  { "id": "a", "longvalue": 1 },
                  { "id": "b", "longvalue": 2 }
                ]
              },
              "schema": {
                "fields": [
                  { "name": "id", "type": "string" },
                  { "name": "longvalue", "type": "int64" }
                ]
              }
            }
            """;

    @Test
    public void testDatasetIdTableIdParameters() throws Exception {
        // datasetId/tableId (without table) passes validate() and must also work in applyParameters
        final String configJson = """
                {
                  "sources": [%s],
                  "sinks": [
                    {
                      "name": "bigquerySink",
                      "module": "bigquery",
                      "inputs": ["create"],
                      "parameters": {
                        "projectId": "myproject",
                        "datasetId": "mydataset",
                        "tableId": "mytable",
                        "method": "STREAMING_INSERTS",
                        "writeDisposition": "WRITE_APPEND",
                        "createDisposition": "CREATE_NEVER",
                        "outputResult": false
                      }
                    }
                  ]
                }
                """.formatted(CREATE_SOURCE_JSON);

        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(configJson));
        Assertions.assertFalse(outputs.containsKey("bigquerySink"));
    }

    @Test
    public void testDestinationFunctionWithTemplate() {
        final SerializableFunction<TableRow, String> fn = BigQuerySink.createDestinationFunction(
                null, "myproject.mydataset.table_${category}", List.of("category"));

        final TableRow rowA = new TableRow().set("category", "a");
        Assertions.assertEquals("myproject.mydataset.table_a", fn.apply(rowA));
        // repeated calls reuse the cached template
        Assertions.assertEquals("myproject.mydataset.table_a", fn.apply(rowA));
        Assertions.assertEquals(
                "myproject.mydataset.table_b",
                fn.apply(new TableRow().set("category", "b")));
    }

    @Test
    public void testDestinationFunctionWithElement() {
        final Schema schema = Schema.builder()
                .withField(Schema.Field.of("category", Schema.FieldType.STRING.withNullable(false)))
                .build();
        final SerializableFunction<MElement, String> fn = BigQuerySink.createDestinationFunction(
                schema, "myproject.mydataset.table_${category}", List.of("category"));

        final MElement element = MElement.of(schema, Map.of("category", "a"), 0L);
        Assertions.assertEquals("myproject.mydataset.table_a", fn.apply(element));
    }

    @Test
    public void testDestinationFunctionStatic() {
        final SerializableFunction<TableRow, String> fn = BigQuerySink.createDestinationFunction(
                null, "myproject.mydataset.mytable", List.of());
        Assertions.assertEquals(
                "myproject.mydataset.mytable",
                fn.apply(new TableRow().set("category", "a")));
    }

    @Test
    public void testTableDescriptionFromInputSchema() {
        final Schema described = Schema.builder()
                .withField("category", Schema.FieldType.STRING)
                .withDescription("Race details (RA)")
                .build();
        Assertions.assertEquals("Race details (RA)", BigQuerySink.tableDescription(described, CREATE_IF_NEEDED));
        // a sink that never creates its tables (also the cdc mode) leaves their descriptions alone:
        // with FILE_LOADS, BigQueryIO would patch the description of the existing table after every load
        Assertions.assertNull(BigQuerySink.tableDescription(described, BigQueryIO.Write.CreateDisposition.CREATE_NEVER));
    }

    @Test
    public void testTableDescriptionWithoutSchemaDescription() {
        final Schema plain = Schema.builder()
                .withField("category", Schema.FieldType.STRING)
                .build();
        Assertions.assertTrue(BigQuerySink.tableDescription(plain, CREATE_IF_NEEDED).startsWith("Auto Generated at "));
        final Schema blank = Schema.builder()
                .withField("category", Schema.FieldType.STRING)
                .withDescription("  ")
                .build();
        Assertions.assertTrue(BigQuerySink.tableDescription(blank, CREATE_IF_NEEDED).startsWith("Auto Generated at "));
        Assertions.assertTrue(BigQuerySink.tableDescription(null, CREATE_IF_NEEDED).startsWith("Auto Generated at "));
    }

    @Test
    public void testTableDescriptionIgnoresGeneratedDescription() {
        // a table this sink created carries "Auto Generated at {time}"; read back by a bigquery
        // source, it must not hand its stale generation time to the next table
        final String generated = "Auto Generated at 2020-01-01T00:00:00.000Z";
        final Schema schema = Schema.builder()
                .withField("category", Schema.FieldType.STRING)
                .withDescription(generated)
                .build();
        final String description = BigQuerySink.tableDescription(schema, CREATE_IF_NEEDED);
        Assertions.assertTrue(description.startsWith("Auto Generated at "));
        Assertions.assertNotEquals(generated, description);
    }

    @Test
    public void testTableDescriptionTruncatedToBigQueryLimit() {
        final Schema schema = Schema.builder()
                .withField("category", Schema.FieldType.STRING)
                .withDescription("x".repeat(20000))
                .build();
        Assertions.assertEquals("x".repeat(16384), BigQuerySink.tableDescription(schema, CREATE_IF_NEEDED));
    }

    @Test
    public void testDynamicDestinationTableTemplate() throws Exception {
        // table with a template expression routes through DynamicDestinationFunc at graph build
        final String configJson = """
                {
                  "sources": [%s],
                  "sinks": [
                    {
                      "name": "bigquerySink",
                      "module": "bigquery",
                      "inputs": ["create"],
                      "parameters": {
                        "projectId": "myproject",
                        "table": "myproject.mydataset.table_${id}",
                        "method": "STREAMING_INSERTS",
                        "writeDisposition": "WRITE_APPEND",
                        "createDisposition": "CREATE_NEVER",
                        "outputResult": false
                      }
                    }
                  ]
                }
                """.formatted(CREATE_SOURCE_JSON);

        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(configJson));
        Assertions.assertFalse(outputs.containsKey("bigquerySink"));
    }

    @Test
    public void testCdcDynamicDestinationTableTemplate() throws Exception {
        // cdc mode + template table: each change record routes to its own destination table,
        // whose schema is fetched from the service at write time (no schema at graph build)
        final String configJson = """
                {
                  "sources": [
                    {
                      "name": "changes",
                      "module": "create",
                      "outputType": "AVRO",
                      "parameters": {
                        "type": "element",
                        "elements": [
                          { "table": "Users", "op": "INSERT", "keys": "{\\"id\\":\\"1\\"}", "after": "{\\"name\\":\\"alice\\"}", "sequence": "ff/0" }
                        ]
                      },
                      "schema": {
                        "fields": [
                          { "name": "table", "type": "string" },
                          { "name": "op", "type": "string" },
                          { "name": "keys", "type": "string" },
                          { "name": "after", "type": "string" },
                          { "name": "sequence", "type": "string" }
                        ]
                      }
                    }
                  ],
                  "sinks": [
                    {
                      "name": "bigquerySink",
                      "module": "bigquery",
                      "inputs": ["changes"],
                      "parameters": {
                        "table": "myproject.mydataset.${table}",
                        "cdc": true,
                        "outputResult": false
                      }
                    }
                  ]
                }
                """;

        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(configJson));
        Assertions.assertFalse(outputs.containsKey("bigquerySink"));
    }

    @Test
    public void testCdcFileLoadsMergesChanges() throws Exception {
        // cdc mode + FILE_LOADS: the changes are staged and merged; the output tells what was merged per table
        final TestPipeline pipeline = cdcMergePipeline();
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(cdcMergeConfig("""
                "table": "myproject.mydataset.${table}", "mergePartitionFilter": true
                """)));
        Assertions.assertTrue(outputs.get("bigquerySink").getSchema().hasField("updatedRows"));
    }

    @Test
    public void testCdcFileLoadsRequiresStagingDatasetForTemplateDataset() throws Exception {
        final IllegalModuleException e = Assertions.assertThrows(IllegalModuleException.class, () -> MPipeline.apply(
                cdcMergePipeline(), Config.load(cdcMergeConfig("\"table\": \"myproject.${table}.changes\""))));
        Assertions.assertTrue(e.getMessage().contains("stagingDataset"), e.getMessage());
        MPipeline.apply(cdcMergePipeline(), Config.load(cdcMergeConfig("""
                "table": "myproject.${table}.changes", "stagingDataset": "myproject.staging"
                """)));
    }

    @Test
    public void testCdcFileLoadsStagingDatasetOfTable() throws Exception {
        Assertions.assertEquals("myproject.mydataset", BigQuerySink.datasetOfTable("myproject.mydataset.${table}"));
        Assertions.assertEquals("myproject.mydataset", BigQuerySink.datasetOfTable("myproject:mydataset.Users"));
        // without a project the staging table is in the project of the jobs, as the table is
        Assertions.assertEquals("mydataset", BigQuerySink.datasetOfTable("mydataset.${table}"));
        // a dot in a template expression does not separate
        Assertions.assertEquals("myproject.mydataset", BigQuerySink.datasetOfTable("myproject.mydataset.${source.database}_${table}"));
        Assertions.assertNull(BigQuerySink.datasetOfTable("myproject.${source.database}.${table}"));
        Assertions.assertNull(BigQuerySink.datasetOfTable("${table}"));

        MPipeline.apply(cdcMergePipeline(), Config.load(cdcMergeConfig("\"table\": \"mydataset.${table}\"")));
        final IllegalModuleException e = Assertions.assertThrows(IllegalModuleException.class, () -> MPipeline.apply(
                cdcMergePipeline(), Config.load(cdcMergeConfig("""
                        "table": "myproject.mydataset.${table}", "stagingDataset": "myproject.staging.changes"
                        """))));
        Assertions.assertTrue(e.getMessage().contains("stagingDataset"), e.getMessage());
    }

    private static TestPipeline cdcMergePipeline() {
        final PipelineOptions options = PipelineOptionsFactory.create();
        options.setTempLocation("gs://mybucket/temp");
        return TestPipeline.fromOptions(options).enableAbandonedNodeEnforcement(false);
    }

    private static String cdcMergeConfig(final String parameters) {
        return """
                {
                  "sources": [
                    {
                      "name": "changes",
                      "module": "create",
                      "parameters": {
                        "type": "element",
                        "elements": [
                          { "table": "Users", "op": "INSERT", "keys": "{\\"id\\":\\"1\\"}", "after": "{\\"name\\":\\"alice\\"}", "sequence": "ff/0" }
                        ]
                      },
                      "schema": {
                        "fields": [
                          { "name": "table", "type": "string" },
                          { "name": "op", "type": "string" },
                          { "name": "keys", "type": "string" },
                          { "name": "after", "type": "string" },
                          { "name": "sequence", "type": "string" }
                        ]
                      }
                    }
                  ],
                  "sinks": [
                    {
                      "name": "bigquerySink",
                      "module": "bigquery",
                      "inputs": ["changes"],
                      "parameters": { "cdc": true, "method": "FILE_LOADS", %s }
                    }
                  ]
                }
                """.formatted(parameters.strip());
    }

    @Test
    public void testReservation() throws Exception {
        final String reservation = "\"reservation\": \"projects/p/locations/US/reservations/r\"";
        // the method of a batch pipeline without method is FILE_LOADS
        MPipeline.apply(cdcMergePipeline(), Config.load(writeConfig(reservation)));
        MPipeline.apply(cdcMergePipeline(), Config.load(writeConfig(reservation + ", \"method\": \"FILE_LOADS\"")));
        MPipeline.apply(cdcMergePipeline(), Config.load(cdcMergeConfig(
                "\"table\": \"myproject.mydataset.${table}\", " + reservation)));

        // the value reaches BigQueryIO: it refuses a reservation once an option changes what DEFAULT stands for
        final TestPipeline storageWriteApi = cdcMergePipeline();
        storageWriteApi.getOptions().as(BigQueryOptions.class).setUseStorageWriteApi(true);
        final Exception refused = Assertions.assertThrows(Exception.class, () -> MPipeline.apply(
                storageWriteApi, Config.load(writeConfig(reservation))));
        Assertions.assertTrue(refused.toString().contains("withLoadJobReservation"), refused.toString());
    }

    @Test
    public void testReservationRequiresFileLoads() {
        final String reservation = "\"reservation\": \"projects/p/locations/US/reservations/r\"";
        for(final String method : List.of("STREAMING_INSERTS", "STORAGE_WRITE_API", "STORAGE_API_AT_LEAST_ONCE")) {
            final IllegalModuleException e = Assertions.assertThrows(IllegalModuleException.class, () -> MPipeline.apply(
                    cdcMergePipeline(), Config.load(writeConfig(reservation + ", \"method\": \"" + method + "\""))));
            Assertions.assertTrue(e.getMessage().contains("requires method: FILE_LOADS. got: " + method), e.getMessage());
        }
        // cdc mode without method uses the Storage Write API
        final IllegalModuleException e = Assertions.assertThrows(IllegalModuleException.class, () -> MPipeline.apply(
                cdcMergePipeline(), Config.load(cdcMergeConfig(
                        "\"table\": \"myproject.mydataset.${table}\", " + reservation)
                        .replace("\"method\": \"FILE_LOADS\",", ""))));
        Assertions.assertTrue(e.getMessage().contains("requires method: FILE_LOADS"), e.getMessage());
    }

    private static String writeConfig(final String parameters) {
        return """
                {
                  "sources": [%s],
                  "sinks": [
                    {
                      "name": "bigquerySink",
                      "module": "bigquery",
                      "inputs": ["create"],
                      "parameters": {
                        "table": "myproject.mydataset.mytable",
                        "writeDisposition": "WRITE_APPEND",
                        %s
                      }
                    }
                  ]
                }
                """.formatted(CREATE_SOURCE_JSON, parameters);
    }

    @Test
    public void testBatchStreamingInsertsDefaultOutputResult() throws Exception {
        // batch pipeline + STREAMING_INSERTS without outputResult: the default outputResult=true
        // must not route to WriteResult.getSuccessfulInserts (unsupported for batch), but fall
        // back to the non-result path
        final String configJson = """
                {
                  "sources": [%s],
                  "sinks": [
                    {
                      "name": "bigquerySink",
                      "module": "bigquery",
                      "inputs": ["create"],
                      "parameters": {
                        "projectId": "myproject",
                        "table": "myproject.mydataset.mytable",
                        "method": "STREAMING_INSERTS",
                        "writeDisposition": "WRITE_APPEND",
                        "createDisposition": "CREATE_NEVER"
                      }
                    }
                  ]
                }
                """.formatted(CREATE_SOURCE_JSON);

        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(configJson));
        Assertions.assertFalse(outputs.containsKey("bigquerySink"));
    }

}
