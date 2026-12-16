package com.mercari.solution.server.api;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.mercari.solution.config.Config;
import com.mercari.solution.util.cloud.VersionedObjectStore;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * {@code system.state} in the server's run / dry run: a dry run reads the store, reports the range and what
 * the commit covers, and commits nothing; a run that is not dry is a real run and moves the positions.
 */
public class PipelineServiceStateTest {

    private static final VersionedObjectStore.MemoryStore STORE = VersionedObjectStore.memory();

    private static String config(final String store) {
        return """
                system:
                  state:
                    store: "%s"
                    waits: [check]
                    cursors:
                      window:
                        initial: "2026-01-01T00:00:00Z"
                        next: "2026-02-01T00:00:00Z"
                sources:
                  - name: input
                    module: create
                    parameters:
                      type: element
                      schema: {fields: [{name: from, type: string}]}
                      elements: [{from: "${state.window.from}"}]
                sinks:
                  - name: log
                    module: debug
                    inputs: [input]
                actions:
                  - name: check
                    module: storage
                    waits: [input]
                    parameters:
                      output: "%s.marker"
                      content: "${state.window.until}"
                      ifGenerationMatch: 0
                """.formatted(store, store);
    }

    @Test
    public void testDryRunReportsTheRangeAndCommitsNothing() {
        final String store = "memory://pipeline-service-state/dry.json";
        final PipelineService.RunResult result = PipelineService.run(config(store), null, true);
        Assertions.assertFalse(result.isError, result.responseText);

        final JsonObject state = JsonParser.parseString(result.responseText).getAsJsonObject().getAsJsonObject("state");
        Assertions.assertEquals(store, state.get("store").getAsString());
        Assertions.assertFalse(state.get("exists").getAsBoolean());
        final JsonObject window = state.getAsJsonObject("cursors").getAsJsonObject("window");
        Assertions.assertEquals("2026-01-01T00:00:00Z", window.get("from").getAsString());
        Assertions.assertEquals("2026-02-01T00:00:00Z", window.get("until").getAsString());
        Assertions.assertTrue(window.get("moved").getAsBoolean());
        Assertions.assertEquals("[\"check\",\"input\"]", state.getAsJsonArray("waited").toString());
        // the debug sink is not waited for, and the answer says so
        Assertions.assertEquals("[\"log\"]", state.getAsJsonArray("notWaited").toString());

        Assertions.assertNull(STORE.get(store));
        Assertions.assertNull(STORE.get(store + ".marker"));
    }

    @Test
    public void testRunCommits() {
        final String store = "memory://pipeline-service-state/run.json";
        final PipelineService.RunResult result = PipelineService.run(config(store), null, false);
        Assertions.assertFalse(result.isError, result.responseText);
        Assertions.assertTrue(JsonParser.parseString(result.responseText).getAsJsonObject().has("state"), result.responseText);

        Assertions.assertEquals("2026-02-01T00:00:00Z", STORE.get(store + ".marker"));
        final JsonObject stored = JsonParser.parseString(STORE.get(store)).getAsJsonObject();
        Assertions.assertEquals("2026-02-01T00:00:00Z", stored.getAsJsonObject("cursors").get("window").getAsString());
    }

    /** With onEmpty: skip and an empty range, a dry run still checks the whole config; a run does nothing. */
    @Test
    public void testSkippedRun() {
        final String store = "memory://pipeline-service-state/skip.json";
        STORE.put(store, "{\"version\":1,\"cursors\":{\"window\":\"2026-02-01T00:00:00Z\"}}");
        final String content = STORE.get(store);
        final String config = config(store).replace("    waits: [check]\n", "    waits: [check]\n    onEmpty: skip\n");

        final PipelineService.RunResult dry = PipelineService.run(config, null, true);
        Assertions.assertFalse(dry.isError, dry.responseText);
        final JsonObject dryJson = JsonParser.parseString(dry.responseText).getAsJsonObject();
        Assertions.assertTrue(dryJson.getAsJsonObject("state").get("skipped").getAsBoolean());
        Assertions.assertTrue(dryJson.getAsJsonObject("spec").getAsJsonArray("modules").size() > 0, dry.responseText);

        final PipelineService.RunResult run = PipelineService.run(config, null, false);
        Assertions.assertFalse(run.isError, run.responseText);
        Assertions.assertEquals(0, JsonParser.parseString(run.responseText).getAsJsonObject()
                .getAsJsonObject("spec").getAsJsonArray("modules").size(), run.responseText);
        Assertions.assertNull(STORE.get(store + ".marker"));
        Assertions.assertEquals(content, STORE.get(store));
    }

    /**
     * commit: false, decided by an arg of the run: the run takes the range of the positions, the answer says
     * it is not committed, and the store is what it was. A launch answers the same range as a preview.
     */
    @Test
    public void testARunThatDoesNotCommit() throws Exception {
        final String store = "memory://pipeline-service-state/no-commit.json";
        STORE.put(store, "{\"version\":1,\"cursors\":{\"window\":\"2026-01-10T00:00:00Z\"}}");
        final String content = STORE.get(store);
        final String config = config(store).replace("    waits: [check]\n", "    waits: [check]\n    commit: \"${args.commit}\"\n");
        Assertions.assertTrue(config.contains("commit: \"${args.commit}\""), config);
        final String args = "{\"commit\":\"false\"}";

        final PipelineService.RunResult run = PipelineService.run(config, args, false);
        Assertions.assertFalse(run.isError, run.responseText);
        final JsonObject state = JsonParser.parseString(run.responseText).getAsJsonObject().getAsJsonObject("state");
        Assertions.assertFalse(state.get("commit").getAsBoolean());
        Assertions.assertEquals("refuse", state.get("onFailures").getAsString());
        final JsonObject window = state.getAsJsonObject("cursors").getAsJsonObject("window");
        Assertions.assertEquals("2026-01-10T00:00:00Z", window.get("from").getAsString());
        Assertions.assertEquals("2026-02-01T00:00:00Z", window.get("until").getAsString());

        // the step after the commit ran over the range, and nothing was committed
        Assertions.assertEquals("2026-02-01T00:00:00Z", STORE.get(store + ".marker"));
        Assertions.assertEquals(content, STORE.get(store));

        // what a launch answers: the range as this server read the store, a preview of what the job reads itself
        final JsonObject systemState = LaunchService.systemState(Config.load(config, null, Config.Format.unknown, args));
        Assertions.assertTrue(systemState.get("preview").getAsBoolean());
        Assertions.assertFalse(systemState.get("commit").getAsBoolean());
        Assertions.assertEquals("2026-01-10T00:00:00Z",
                systemState.getAsJsonObject("cursors").getAsJsonObject("window").get("from").getAsString());
        final JsonObject committing = LaunchService.systemState(Config.load(config, null, Config.Format.unknown, "{\"commit\":\"true\"}"));
        Assertions.assertTrue(committing.get("commit").getAsBoolean());
    }

}
