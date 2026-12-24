package com.mercari.solution.module.sink;

import com.mercari.solution.MPipeline;
import com.mercari.solution.config.Config;
import com.mercari.solution.module.MCollection;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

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

    /**
     * The database of the source and that of the sink are the ones Beam sends the requests to, which its steps show as
     * their display data. Before 2.79 Beam dropped that of a write or a delete when another setting followed it.
     */
    @Test
    public void testDatabaseId() throws Exception {
        for(final boolean delete : new boolean[]{false, true}) {
            for(final boolean enableRampupThrottling : new boolean[]{false, true}) {
                final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
                MPipeline.apply(pipeline, Config.load("""
                        {
                          "sources": [
                            {
                              "name": "datastore",
                              "module": "datastore",
                              "parameters": {
                                "projectId": "test-project",
                                "databaseId": "from-database",
                                "gql": "SELECT * FROM MyKind",
                                "namespace": "ns",
                                "numQuerySplits": 1,
                                "emulatorHost": "localhost:8081"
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
                              "inputs": ["datastore"],
                              "parameters": {
                                "projectId": "test-project",
                                "databaseId": "to-database",
                                "kind": "MyKind",
                                "keyFields": ["id"],
                                "delete": %s,
                                "enableRampupThrottling": %s,
                                "emulatorHost": "localhost:8081"
                              }
                            }
                          ]
                        }
                        """.formatted(delete, enableRampupThrottling)));

                final Set<Object> databaseIds = new HashSet<>();
                pipeline.traverseTopologically(new Pipeline.PipelineVisitor.Defaults() {
                    @Override
                    public CompositeBehavior enterCompositeTransform(final TransformHierarchy.Node node) {
                        if(node.getTransform() != null) {
                            DisplayData.from(node.getTransform()).items().stream()
                                    .filter(item -> "databaseId".equals(item.getKey()))
                                    .forEach(item -> databaseIds.add(item.getValue()));
                        }
                        return CompositeBehavior.ENTER_TRANSFORM;
                    }
                });
                Assertions.assertEquals(Set.of("from-database", "to-database"), databaseIds);
            }
        }
    }

}
