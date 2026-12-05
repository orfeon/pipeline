package com.mercari.solution.module.sink;

import com.mercari.solution.MPipeline;
import com.mercari.solution.config.Config;
import com.mercari.solution.module.MCollection;
import org.apache.beam.sdk.testing.TestPipeline;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

/**
 * Assembly-only tests for the bigtable sink (no Bigtable is contacted: the pipeline is not run).
 * The write path itself is covered by {@code BigtableIT} against the emulator.
 */
public class BigtableSinkTest {

    private static String configJson(final String withWriteResults) {
        return """
                {
                  "sources": [
                    {
                      "name": "create",
                      "module": "create",
                      "parameters": {
                        "type": "element",
                        "elements": [ { "id": "a", "value": 1 } ]
                      },
                      "schema": {
                        "fields": [
                          { "name": "id", "type": "string" },
                          { "name": "value", "type": "int64" }
                        ]
                      }
                    }
                  ],
                  "sinks": [
                    {
                      "name": "bigtableSink",
                      "module": "bigtable",
                      "inputs": ["create"],
                      "parameters": {
                        "projectId": "test-project",
                        "instanceId": "test-instance",
                        "tableId": "MyTable",
                        "rowKey": "${id}",
                        %s
                        "columns": [ { "family": "f" } ],
                        "emulatorHost": "localhost:8086"
                      }
                    }
                  ],
                  "actions": [
                    {
                      "name": "after",
                      "module": "mock",
                      "waits": ["bigtableSink"],
                      "parameters": { "message": "written" }
                    }
                  ]
                }
                """.formatted(withWriteResults);
    }

    /**
     * The sink registers its write results whatever withWriteResults says, so a step can wait on
     * it. With the parameter left out (or false) it used to register nothing, and the waiting
     * step could not be assembled ("No input for modules: after").
     */
    @Test
    public void testSinkCanBeWaitedOnByDefault() throws Exception {
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(configJson("")));

        Assertions.assertTrue(outputs.containsKey("after"), "outputs: " + outputs.keySet());
        final MCollection result = outputs.get("bigtableSink");
        Assertions.assertNotNull(result, "outputs: " + outputs.keySet());
        Assertions.assertTrue(result.getSchema().hasField("rowsWritten"));
    }

    @Test
    public void testSinkCanBeWaitedOnWithWriteResultsFalse() throws Exception {
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Map<String, MCollection> outputs = MPipeline.apply(
                pipeline, Config.load(configJson("\"withWriteResults\": false,")));

        Assertions.assertTrue(outputs.containsKey("after"), "outputs: " + outputs.keySet());
        Assertions.assertTrue(outputs.containsKey("bigtableSink"), "outputs: " + outputs.keySet());
    }

    @Test
    public void testSinkCanBeWaitedOnWithWriteResultsTrue() throws Exception {
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Map<String, MCollection> outputs = MPipeline.apply(
                pipeline, Config.load(configJson("\"withWriteResults\": true,")));

        Assertions.assertTrue(outputs.containsKey("after"), "outputs: " + outputs.keySet());
        Assertions.assertTrue(outputs.containsKey("bigtableSink"), "outputs: " + outputs.keySet());
    }

}
