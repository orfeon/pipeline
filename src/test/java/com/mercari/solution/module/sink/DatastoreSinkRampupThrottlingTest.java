package com.mercari.solution.module.sink;

import com.mercari.solution.MPipeline;
import com.mercari.solution.config.Config;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.testing.TestPipeline;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * Assembly-only tests for the datastore sink's enableRampupThrottling (no Datastore is contacted:
 * the pipeline is not run). Beam throttles the ramp-up of writes and deletes with a step of its
 * own, so the setting shows in the names of the assembled steps.
 */
public class DatastoreSinkRampupThrottlingTest {

    private static String configJson(final boolean delete, final Boolean enableRampupThrottling) {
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
                        %s
                        "emulatorHost": "localhost:8081"
                      }
                    }
                  ]
                }
                """.formatted(
                        delete,
                        enableRampupThrottling == null ? "" : "\"enableRampupThrottling\": " + enableRampupThrottling + ",");
    }

    private static List<String> rampupSteps(final boolean delete, final Boolean enableRampupThrottling) throws Exception {
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        MPipeline.apply(pipeline, Config.load(configJson(delete, enableRampupThrottling)));
        final List<String> names = new ArrayList<>();
        pipeline.traverseTopologically(new Pipeline.PipelineVisitor.Defaults() {
            @Override
            public void visitPrimitiveTransform(final TransformHierarchy.Node node) {
                if(node.getFullName().toLowerCase().contains("ramp-up")) {
                    names.add(node.getFullName());
                }
            }
        });
        return names;
    }

    /** The default is no throttling, in delete mode as in write mode: delete mode used to throttle always. */
    @Test
    public void testDeleteDoesNotThrottleByDefault() throws Exception {
        Assertions.assertEquals(List.of(), rampupSteps(true, null));
        Assertions.assertEquals(List.of(), rampupSteps(true, false));
    }

    @Test
    public void testDeleteThrottlesWhenEnabled() throws Exception {
        final List<String> steps = rampupSteps(true, true);
        Assertions.assertFalse(steps.isEmpty(), "a ramp-up throttling step is expected under DeleteEntity");
        Assertions.assertTrue(steps.stream().allMatch(s -> s.contains("DeleteEntity")), steps.toString());
    }

    @Test
    public void testWriteFollowsTheSetting() throws Exception {
        Assertions.assertEquals(List.of(), rampupSteps(false, null));
        final List<String> steps = rampupSteps(false, true);
        Assertions.assertFalse(steps.isEmpty(), "a ramp-up throttling step is expected under WriteEntity");
        Assertions.assertTrue(steps.stream().allMatch(s -> s.contains("WriteEntity")), steps.toString());
    }

}
