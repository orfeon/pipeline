package com.mercari.solution.module.source;

import com.mercari.solution.MPipeline;
import com.mercari.solution.config.Config;
import com.mercari.solution.module.IllegalModuleException;
import org.apache.beam.sdk.testing.TestPipeline;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

/**
 * Launch-time validation tests for the spanner source tables mode. The tables.query content
 * checks run before any Spanner connection is opened, so no emulator is required here;
 * the read paths themselves are covered by SpannerIT.
 */
public class SpannerSourceTest {

    private final transient TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);

    private static String tablesConfigJson(final String tablesJson) {
        return """
                {
                  "sources": [
                    {
                      "name": "spanner",
                      "module": "spanner",
                      "parameters": {
                        "projectId": "fake-project",
                        "instanceId": "fake-instance",
                        "databaseId": "fake-database",
                        "tables": %s
                      }
                    }
                  ]
                }
                """.formatted(tablesJson);
    }

    @Test
    public void testTablesQueryWithoutTableVariableThrows() throws Exception {
        final Config config = Config.load(tablesConfigJson("""
                { "includes": ["Users"], "query": "SELECT * FROM Users" }
                """));
        final IllegalModuleException e = Assertions.assertThrows(
                IllegalModuleException.class, () -> MPipeline.apply(pipeline, config));
        Assertions.assertTrue(e.getMessage().contains("must reference ${table}"), "unexpected message: " + e.getMessage());
    }

    @Test
    public void testTablesQueryWithSplitterThrows() throws Exception {
        final Config config = Config.load(tablesConfigJson("""
                { "query": "SELECT * FROM ${table} --SPLITTER-- SELECT 1 FROM ${table}" }
                """));
        final IllegalModuleException e = Assertions.assertThrows(
                IllegalModuleException.class, () -> MPipeline.apply(pipeline, config));
        Assertions.assertTrue(e.getMessage().contains("does not support"), "unexpected message: " + e.getMessage());
    }

    @Test
    public void testTablesQueryMustBeStringThrows() throws Exception {
        final Config config = Config.load(tablesConfigJson("""
                { "query": ["SELECT * FROM ${table}"] }
                """));
        Assertions.assertThrows(IllegalModuleException.class, () -> MPipeline.apply(pipeline, config));
    }

    @Test
    public void testTablesWithTableParameterThrows() throws Exception {
        final String configJson = """
                {
                  "sources": [
                    {
                      "name": "spanner",
                      "module": "spanner",
                      "parameters": {
                        "projectId": "fake-project",
                        "instanceId": "fake-instance",
                        "databaseId": "fake-database",
                        "table": "Users",
                        "tables": ["*"]
                      }
                    }
                  ]
                }
                """;
        final Config config = Config.load(configJson);
        Assertions.assertThrows(IllegalModuleException.class, () -> MPipeline.apply(pipeline, config));
    }

    private static String changeStreamConfigJson(final String moduleFields, final String parameterFields, final String changeStreamFields) {
        return """
                {
                  "sources": [
                    {
                      "name": "spanner",
                      "module": "spanner",
                      %s
                      "parameters": {
                        %s
                        "projectId": "fake-project",
                        "instanceId": "fake-instance",
                        "databaseId": "fake-database",
                        "changeStream": { %s }
                      }
                    }
                  ]
                }
                """.formatted(moduleFields, parameterFields, changeStreamFields);
    }

    private static final String MODE_CDC = "\"mode\": \"changeDataCapture\",";

    private String assemblyError(final String configJson) throws Exception {
        final Config config = Config.load(configJson);
        final IllegalModuleException e = Assertions.assertThrows(
                IllegalModuleException.class, () -> MPipeline.apply(pipeline, config));
        return e.getMessage();
    }

    /** The mode is read from the parameters, from the module, or from both: the change stream is validated in each case. */
    @Test
    public void testModeInParametersOrModule() throws Exception {
        for(final String[] mode : new String[][]{{"", MODE_CDC}, {MODE_CDC, ""}, {MODE_CDC, MODE_CDC}}) {
            final String message = assemblyError(changeStreamConfigJson(mode[0], mode[1], ""));
            Assertions.assertTrue(message.contains("requires 'changeStreamName' parameter"), "unexpected message: " + message);
        }
    }

    @Test
    public void testDifferentModesThrow() throws Exception {
        final String message = assemblyError(changeStreamConfigJson(MODE_CDC, "\"mode\": \"view\",", ""));
        Assertions.assertTrue(message.contains("two different modes"), "unexpected message: " + message);
    }

    /** The metadata instance and database must not default to those of the source in another project. */
    @Test
    public void testMetadataProjectRequiresInstanceAndDatabase() throws Exception {
        final String project = "\"changeStreamName\": \"CS\", \"metadataProjectId\": \"fake-metadata-project\"";
        for(final String fields : List.of("", ", \"metadataInstance\": \"i\"", ", \"metadataDatabase\": \"d\"")) {
            final String message = assemblyError(changeStreamConfigJson("", MODE_CDC, project + fields));
            Assertions.assertTrue(message.contains("requires 'metadataInstance' and 'metadataDatabase'"), "unexpected message: " + message);
        }
    }

    @Test
    public void testBoundedChangeStreamParameters() throws Exception {
        final String name = "\"changeStreamName\": \"CS\", ";
        final String start = "\"inclusiveStartAt\": \"2024-01-01T00:00:00Z\", ";
        final String[][] cases = {
                {"\"exclusiveEndAt\": \"2024-01-02T00:00:00Z\"", "only with 'bounded: true'"},
                {"\"bounded\": true", "requires 'inclusiveStartAt'"},
                {start + "\"bounded\": true, \"inclusiveEndAt\": \"2024-01-02T00:00:00Z\", \"exclusiveEndAt\": \"2024-01-02T00:00:00Z\"", "must not set both"},
                {start + "\"bounded\": true, \"exclusiveEndAt\": \"2999-01-01T00:00:00Z\"", "to be in the past"},
                {start + "\"bounded\": true, \"exclusiveEndAt\": \"2023-01-01T00:00:00Z\"", "is after its end"},
                {start + "\"bounded\": true, \"exclusiveEndAt\": \"yesterday\"", "illegal timestamp 'exclusiveEndAt'"},
                {start + "\"bounded\": true, \"exclusiveEndAt\": \"2024-01-02T00:00:00Z\", \"sliceDuration\": \"soon\"", "illegal duration"},
                {start + "\"bounded\": true, \"exclusiveEndAt\": \"2024-01-02T00:00:00Z\", \"sliceDuration\": \"1s\"", "use a longer slice duration"}};
        for(final String[] c : cases) {
            final String message = assemblyError(changeStreamConfigJson("", MODE_CDC, name + c[0]));
            Assertions.assertTrue(message.contains(c[1]), "expected: " + c[1] + ", message: " + message);
        }
    }

}
