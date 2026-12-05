package com.mercari.solution.module.sink;

import com.mercari.solution.MPipeline;
import com.mercari.solution.config.Config;
import com.mercari.solution.module.MCollection;
import org.apache.beam.sdk.testing.TestPipeline;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

/**
 * Assembly-only tests for the datastore sink (no Datastore is contacted: the pipeline is not run).
 * The write and delete paths themselves are covered by {@code DatastoreIT} against the emulator.
 */
public class DatastoreSinkTest {

    private static String configJson(final boolean delete) {
        return """
                {
                  "sources": [
                    {
                      "name": "create",
                      "module": "create",
                      "parameters": {
                        "type": "element",
                        "elements": [ { "id": "a" } ]
                      },
                      "schema": {
                        "fields": [ { "name": "id", "type": "string" } ]
                      }
                    }
                  ],
                  "sinks": [
                    {
                      "name": "datastoreSink",
                      "module": "datastore",
                      "inputs": ["create"],
                      "parameters": {
                        "projectId": "test-project",
                        "kind": "MyKind",
                        "keyFields": ["id"],
                        "delete": %s,
                        "emulatorHost": "localhost:8081"
                      }
                    }
                  ],
                  "actions": [
                    {
                      "name": "after",
                      "module": "mock",
                      "waits": ["datastoreSink"],
                      "parameters": { "message": "done" }
                    }
                  ]
                }
                """.formatted(delete);
    }

    /**
     * Delete mode registers the same summary as write mode, so a step can wait on it. It used to
     * register nothing, and the waiting step could not be assembled ("No input for modules: after").
     */
    @Test
    public void testDeleteCanBeWaitedOn() throws Exception {
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(configJson(true)));

        Assertions.assertTrue(outputs.containsKey("after"), "outputs: " + outputs.keySet());
        final MCollection result = outputs.get("datastoreSink");
        Assertions.assertNotNull(result, "outputs: " + outputs.keySet());
        Assertions.assertTrue(result.getSchema().hasField("numWrites"));
        Assertions.assertTrue(result.getSchema().hasField("numBytes"));
    }

    @Test
    public void testWriteCanBeWaitedOn() throws Exception {
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(configJson(false)));

        Assertions.assertTrue(outputs.containsKey("after"), "outputs: " + outputs.keySet());
        Assertions.assertTrue(outputs.containsKey("datastoreSink"), "outputs: " + outputs.keySet());
    }

}
