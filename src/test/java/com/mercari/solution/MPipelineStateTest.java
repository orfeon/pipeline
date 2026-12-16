package com.mercari.solution;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.mercari.solution.config.Config;
import com.mercari.solution.config.State;
import com.mercari.solution.module.MCollection;
import com.mercari.solution.module.MElement;
import com.mercari.solution.module.StateCommit;
import com.mercari.solution.module.action.ActionResult;
import com.mercari.solution.util.cloud.VersionedObjectStore;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * {@code system.state} end to end: the range of a run is read from the store when its config is loaded, and
 * the commit — a step of the pipeline — moves the positions once the steps {@code state.waits} names have
 * completed, unless another run moved them in the meantime. The store is the in-process one
 * ({@code memory://}); the sinks write under target/.
 */
public class MPipelineStateTest {

    private static final VersionedObjectStore.MemoryStore STORE = VersionedObjectStore.memory();

    private static final String BASE_DIR = "target/mpipeline-state-test";

    private static String state(final String store, final String waits, final String next) {
        return """
                system:
                  state:
                    store: "%s"
                    waits: [%s]
                    cursors:
                      window:
                        initial: "2026-01-01T00:00:00Z"
                        next: "%s"
                """.formatted(store, waits, next);
    }

    private static final String SOURCE = """
            sources:
              - name: input
                module: create
                parameters:
                  type: element
                  schema:
                    fields:
                      - {name: from, type: string}
                      - {name: until, type: string}
                  elements:
                    - {from: "${state.window.from}", until: "${state.window.until}"}
            """;

    private static String storageSink(final String name, final String dir) {
        return """
                  - name: %s
                    module: storage
                    inputs: [input]
                    parameters:
                      output: %s/%s/data
                      format: json
                      suffix: .json
                      numShards: 1
                """.formatted(name, dir, name);
    }

    private static String config(final String name, final String waits, final String next) {
        return state(store(name), waits, next) + SOURCE + "sinks:\n" + storageSink("out", BASE_DIR + "/" + name);
    }

    private static String store(final String name) {
        return "memory://mpipeline-state/" + name + ".json";
    }

    private static void cleanDir(final String name) throws IOException {
        final Path path = Path.of(BASE_DIR, name);
        if(Files.exists(path)) {
            try(Stream<Path> walk = Files.walk(path)) {
                walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    /** The range the sink of the run wrote: the one record the source made of the two placeholders. */
    private static void assertWritten(final String name, final String from, final String until) throws IOException {
        final List<String> lines = Files.readAllLines(Path.of(BASE_DIR, name, "out", "data.json"), StandardCharsets.UTF_8);
        Assertions.assertEquals(1, lines.size(), lines::toString);
        final JsonObject json = JsonParser.parseString(lines.getFirst()).getAsJsonObject();
        Assertions.assertEquals(from, json.get("from").getAsString());
        Assertions.assertEquals(until, json.get("until").getAsString());
    }

    private static JsonObject stored(final String name) {
        final String content = STORE.get(store(name));
        return content == null ? null : JsonParser.parseString(content).getAsJsonObject();
    }

    private static long generation(final String name) {
        return STORE.read(store(name), State.MAX_DOCUMENT_BYTES).generation();
    }

    /** Runs the config and checks the one envelope its commit emits. */
    private static void run(final Config config, final String expectedState) {
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, config);
        Assertions.assertTrue(outputs.containsKey(State.NAME), "outputs: " + outputs.keySet());
        Assertions.assertEquals(ActionResult.createOutputSchema().toJsonObject(), outputs.get(State.NAME).getSchema().toJsonObject());
        PAssert.that(outputs.get(State.NAME).getCollection()).satisfies(envelopes -> {
            final List<String> states = new ArrayList<>();
            for(final MElement envelope : envelopes) {
                Assertions.assertEquals("state", envelope.getPrimitiveValue("service"));
                Assertions.assertEquals("commit", envelope.getPrimitiveValue("operation"));
                states.add(String.valueOf(envelope.getPrimitiveValue("state")));
            }
            Assertions.assertEquals(List.of(expectedState), states);
            return null;
        });
        pipeline.run().waitUntilFinish();
    }

    private static String messages(final Throwable e) {
        final StringBuilder messages = new StringBuilder();
        for(Throwable t = e; t != null; t = t.getCause()) {
            messages.append(t.getMessage()).append('\n');
        }
        return messages.toString();
    }

    private static String assemblyFailure(final String configYaml) throws IOException {
        final Config config = Config.load(configYaml);
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        return messages(Assertions.assertThrows(RuntimeException.class, () -> MPipeline.apply(pipeline, config)));
    }

    /** Two runs in a row: the second starts where the first one committed. */
    @Test
    public void testARunStartsWhereTheLastOneCommitted() throws Exception {
        final String name = "consecutive";
        cleanDir(name);

        final Config first = Config.load(config(name, "out", "2026-02-01T00:00:00Z"));
        run(first, "DONE");
        assertWritten(name, "2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z");
        final JsonObject afterFirst = stored(name);
        Assertions.assertEquals("2026-02-01T00:00:00Z", afterFirst.getAsJsonObject("cursors").get("window").getAsString());
        Assertions.assertEquals(first.getState().getRunId(), afterFirst.getAsJsonObject("run").get("id").getAsString());
        Assertions.assertEquals("2026-01-01T00:00:00Z", afterFirst.getAsJsonObject("run").getAsJsonObject("from").get("window").getAsString());
        Assertions.assertTrue(afterFirst.getAsJsonObject("run").has("committedAt"));

        cleanDir(name);
        final Config second = Config.load(config(name, "out", "2026-03-01T00:00:00Z"));
        Assertions.assertEquals(generation(name), second.getState().getGeneration());
        run(second, "DONE");
        assertWritten(name, "2026-02-01T00:00:00Z", "2026-03-01T00:00:00Z");
        Assertions.assertEquals("2026-03-01T00:00:00Z", stored(name).getAsJsonObject("cursors").get("window").getAsString());
        Assertions.assertEquals(second.getState().getRunId(), stored(name).getAsJsonObject("run").get("id").getAsString());
    }

    /**
     * Two runs loaded from the same position: the one that commits second finds the object moved and fails,
     * so the position neither moves back nor skips. What it wrote stays written.
     */
    @Test
    public void testAnOverlappingRunDoesNotCommit() throws Exception {
        final String name = "overlap";
        cleanDir(name);

        final Config slow = Config.load(config(name, "out", "2026-02-01T00:00:00Z"));
        final Config fast = Config.load(config(name, "out", "2026-02-02T00:00:00Z"));
        run(fast, "DONE");
        final long generation = generation(name);

        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        MPipeline.apply(pipeline, slow);
        final RuntimeException e = Assertions.assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish());
        final String messages = messages(e);
        Assertions.assertTrue(messages.contains("system.state: the positions were not committed"), messages);
        Assertions.assertTrue(messages.contains("did not exist when this run read it"), messages);
        Assertions.assertTrue(messages.contains("another run committed while this one was running"), messages);

        Assertions.assertEquals(generation, generation(name));
        Assertions.assertEquals("2026-02-02T00:00:00Z", stored(name).getAsJsonObject("cursors").get("window").getAsString());
        Assertions.assertEquals(fast.getState().getRunId(), stored(name).getAsJsonObject("run").get("id").getAsString());
    }

    /** A step named in state.waits that fails fails the job before the commit: the next run takes the range again. */
    @Test
    public void testAFailedStepLeavesThePositions() throws Exception {
        final String name = "failed";
        cleanDir(name);
        final String configYaml = config(name, "out, check", "2026-02-01T00:00:00Z") + """
                actions:
                  - name: check
                    module: mock
                    waits: [out]
                    parameters:
                      message: checked
                      fail: true
                      nonRetryable: true
                """;
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        MPipeline.apply(pipeline, Config.load(configYaml));
        Assertions.assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish());
        Assertions.assertNull(stored(name));

        final Config retry = Config.load(configYaml.replace("fail: true", "fail: false"));
        Assertions.assertEquals("2026-01-01T00:00:00Z", retry.getState().getCursors().get("window").from());
        cleanDir(name);
        run(retry, "DONE");
        Assertions.assertEquals("2026-02-01T00:00:00Z", stored(name).getAsJsonObject("cursors").get("window").getAsString());
    }

    /** An empty range runs over nothing and leaves the object alone: its generation changes only when a position does. */
    @Test
    public void testAnEmptyRangeWritesNothing() throws Exception {
        final String name = "empty";
        cleanDir(name);
        run(Config.load(config(name, "out", "2026-02-01T00:00:00Z")), "DONE");
        final long generation = generation(name);
        final String content = STORE.get(store(name));

        cleanDir(name);
        final Config again = Config.load(config(name, "out", "2026-02-01T00:00:00Z"));
        Assertions.assertFalse(again.getState().moved());
        run(again, "SKIPPED");
        assertWritten(name, "2026-02-01T00:00:00Z", "2026-02-01T00:00:00Z");
        Assertions.assertEquals(generation, generation(name));
        Assertions.assertEquals(content, STORE.get(store(name)));

        // before any run has committed, too: nothing is created
        final Config initial = Config.load(config("empty-initial", "out", "2026-01-01T00:00:00Z"));
        cleanDir("empty-initial");
        run(initial, "SKIPPED");
        Assertions.assertNull(stored("empty-initial"));
    }

    /**
     * A step that waits on the commit runs when the commit has completed, and a commit that had nothing to
     * store has completed: such a step is not one that runs "only when a position moved".
     */
    @Test
    public void testAStepAfterTheCommitRunsOverAnEmptyRangeToo() throws Exception {
        final String name = "empty-after";
        cleanDir(name);
        final String marker = "memory://mpipeline-state/empty-after.marker";
        final Config config = Config.load(config(name, "out", "2026-01-01T00:00:00Z") + """
                actions:
                  - name: marker
                    module: storage
                    waits: [system.state]
                    parameters:
                      output: %s
                      content: "${state.window.until}"
                      ifGenerationMatch: 0
                """.formatted(marker));
        Assertions.assertFalse(config.getState().moved());
        run(config, "SKIPPED");
        Assertions.assertNull(stored(name));
        Assertions.assertEquals("2026-01-01T00:00:00Z", STORE.get(marker));
    }

    /**
     * The step is executed at least once. Its second execution finds the object moved, by this run: that is a
     * commit that went through, not another writer.
     */
    @Test
    public void testASecondExecutionOfTheCommitSucceeds() throws Exception {
        final String name = "idempotent";
        final State state = Config.load(config(name, "out", "2026-02-01T00:00:00Z")).getState();

        final ActionResult first = StateCommit.commit(state, "job-1", STORE);
        Assertions.assertEquals("DONE", first.getState());
        Assertions.assertEquals(store(name), first.getJobId());
        final JsonObject payload = JsonParser.parseString(first.getPayload()).getAsJsonObject();
        Assertions.assertEquals(generation(name), payload.get("generation").getAsLong());
        Assertions.assertEquals("2026-02-01T00:00:00Z", payload.getAsJsonObject("cursors").getAsJsonObject("window").get("until").getAsString());
        final String content = STORE.get(store(name));

        final ActionResult second = StateCommit.commit(state, "job-1", STORE);
        Assertions.assertEquals("DONE", second.getState());
        Assertions.assertEquals("already committed", JsonParser.parseString(second.getPayload()).getAsJsonObject().get("note").getAsString());
        Assertions.assertEquals(content, STORE.get(store(name)));

        // what a run that read the same position finds is another matter
        final State other = Config.load(config(name, "out", "2026-02-01T00:00:00Z").replace(store(name), store(name + "-other"))).getState();
        StateCommit.commit(other, "job-2", STORE);
        STORE.put(store(name + "-other"), "not a state object");
        final IllegalStateException e = Assertions.assertThrows(IllegalStateException.class, () -> StateCommit.commit(other, "job-2", STORE));
        Assertions.assertTrue(e.getMessage().contains("holding something that is not a state object"), e.getMessage());

        // an object that was read and is gone at the commit is not a first run
        STORE.put(store(name + "-deleted"), "{\"version\":1,\"cursors\":{\"window\":\"2026-01-15T00:00:00Z\"}}");
        final State deleted = Config.load(config(name, "out", "2026-02-01T00:00:00Z").replace(store(name), store(name + "-deleted"))).getState();
        STORE.delete(store(name + "-deleted"));
        Assertions.assertTrue(Assertions.assertThrows(IllegalStateException.class, () -> StateCommit.commit(deleted, "job-3", STORE))
                .getMessage().contains("does not exist now"));
        Assertions.assertNull(STORE.get(store(name + "-deleted")));
    }

    /** sinks.* in state.waits is every sink, and another step can wait on the commit. */
    @Test
    public void testEverySinkAndAStepAfterTheCommit() throws Exception {
        final String name = "all-sinks";
        cleanDir(name);
        final String marker = "memory://mpipeline-state/all-sinks.marker";
        final String configYaml = state(store(name), "sinks.*", "2026-02-01T00:00:00Z") + SOURCE + "sinks:\n"
                + storageSink("out", BASE_DIR + "/" + name)
                + storageSink("copy", BASE_DIR + "/" + name)
                + """
                actions:
                  - name: marker
                    module: storage
                    waits: [system.state]
                    parameters:
                      output: %s
                      content: "${state.window.until}"
                      ifGenerationMatch: 0
                """.formatted(marker);
        final Config config = Config.load(configYaml);
        final State.Coverage coverage = config.getState().coverage(config);
        Assertions.assertEquals(List.of("out", "copy", "input"), coverage.waited());
        Assertions.assertEquals(List.of(), coverage.notWaited());
        Assertions.assertEquals(List.of("marker"), coverage.after());

        run(config, "DONE");
        assertWritten(name, "2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z");
        Assertions.assertTrue(Files.exists(Path.of(BASE_DIR, name, "copy", "data.json")));
        Assertions.assertEquals("2026-02-01T00:00:00Z", stored(name).getAsJsonObject("cursors").get("window").getAsString());
        Assertions.assertEquals("2026-02-01T00:00:00Z", STORE.get(marker));
    }

    /** A name in state.waits works as one in a module's waits: what cannot be waited on is an error naming it. */
    @Test
    public void testWaitsThatCannotBeWaitedOn() throws Exception {
        final String name = "waits";
        final String debug = """
                  - name: log
                    module: debug
                    inputs: [input]
                """;

        String messages = assemblyFailure(config(name, "nosuch", "2026-02-01T00:00:00Z"));
        Assertions.assertTrue(messages.contains("system.state.waits names no step of this pipeline (a module that is not ignored): nosuch"), messages);

        // an ignored module is not a step
        messages = assemblyFailure(config(name, "log", "2026-02-01T00:00:00Z") + debug + "    ignore: true\n");
        Assertions.assertTrue(messages.contains("system.state.waits names no step of this pipeline"), messages);

        // a sink that registers no result
        messages = assemblyFailure(config(name, "out, log", "2026-02-01T00:00:00Z") + debug);
        Assertions.assertTrue(messages.contains("system.state.waits: these register no result to wait on: log"), messages);

        messages = assemblyFailure(config(name, "sinks.*", "2026-02-01T00:00:00Z") + debug);
        Assertions.assertTrue(messages.contains("these sinks register no result to wait on: log (module: debug)"), messages);

        messages = assemblyFailure(state(store(name), "sinks.*", "2026-02-01T00:00:00Z") + SOURCE + """
                actions:
                  - name: only
                    module: mock
                    inputs: [input]
                    parameters: {message: done}
                """);
        Assertions.assertTrue(messages.contains("there is no sink to wait on"), messages);

        // nothing was committed by any of them
        Assertions.assertNull(stored(name));
    }

    @Test
    public void testReservedName() throws Exception {
        // a step that waits on a commit the config does not have
        String messages = assemblyFailure(SOURCE.replace("${state.window.from}", "a").replace("${state.window.until}", "b") + """
                sinks:
                  - name: log
                    module: debug
                    inputs: [input]
                    waits: [system.state]
                """);
        Assertions.assertTrue(messages.contains("waits: system.state is the commit of system.state, which this config does not declare."
                + " Steps waiting on it: log"), messages);

        // without a state the name is not taken: a module called system.state is waited on as any other
        final Config named = Config.load(SOURCE.replace("${state.window.from}", "a").replace("${state.window.until}", "b")
                .replace("name: input", "name: system.state") + """
                sinks:
                  - name: out
                    module: storage
                    inputs: [system.state]
                    waits: [system.state]
                    parameters:
                      output: %s/reserved-named/data
                      format: json
                """.formatted(BASE_DIR));
        final Map<String, MCollection> outputs = MPipeline.apply(TestPipeline.create().enableAbandonedNodeEnforcement(false), named);
        Assertions.assertTrue(outputs.containsKey("out"), "outputs: " + outputs.keySet());

        // a module of that name next to a state
        messages = assemblyFailure(config("reserved", "out", "2026-02-01T00:00:00Z") + """
                  - name: system.state
                    module: debug
                    inputs: [input]
                """);
        Assertions.assertTrue(messages.contains("rename the module of that name"), messages);
    }

    /** A streaming job outlives any range fixed at its start, and its commit would never fire. */
    @Test
    public void testNotForStreaming() throws Exception {
        final Config config = Config.load(config("streaming", "out", "2026-02-01T00:00:00Z"));
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        pipeline.getOptions().as(StreamingOptions.class).setStreaming(true);
        final String messages = messages(Assertions.assertThrows(RuntimeException.class, () -> MPipeline.apply(pipeline, config)));
        Assertions.assertTrue(messages.contains("system.state is for batch pipelines"), messages);
        Assertions.assertNull(stored("streaming"));

        // a run that onEmpty: skip would skip is refused as well: skipped, it would be a streaming job that never ends
        final Config skipping = Config.load(config("streaming-skip", "out", "2026-01-01T00:00:00Z")
                .replace("    waits: [out]\n", "    waits: [out]\n    onEmpty: skip\n"));
        Assertions.assertTrue(skipping.getState().skips());
        final TestPipeline skipped = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        skipped.getOptions().as(StreamingOptions.class).setStreaming(true);
        final String skippedMessages = messages(Assertions.assertThrows(RuntimeException.class, () -> MPipeline.applyRun(skipped, skipping)));
        Assertions.assertTrue(skippedMessages.contains("system.state is for batch pipelines"), skippedMessages);
    }

    /**
     * onEmpty: skip: a run whose ranges are all empty builds no module, so nothing is read, written or
     * committed. Checking the config — a dry run, a validation — still assembles all of it.
     */
    @Test
    public void testAnEmptyRangeCanSkipTheRun() throws Exception {
        final String name = "skip";
        cleanDir(name);
        final String configYaml = config(name, "out", "2026-02-01T00:00:00Z").replace("    waits: [out]\n", "    waits: [out]\n    onEmpty: skip\n");
        run(Config.load(configYaml), "DONE");
        final long generation = generation(name);

        cleanDir(name);
        final Config again = Config.load(configYaml);
        Assertions.assertTrue(again.getState().skips());
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        Assertions.assertTrue(MPipeline.applyRun(pipeline, again).isEmpty());
        pipeline.run().waitUntilFinish();
        Assertions.assertFalse(Files.exists(Path.of(BASE_DIR, name, "out")), "the sink was not built");
        Assertions.assertEquals(generation, generation(name));

        // what checks the config assembles it
        final TestPipeline check = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        Assertions.assertTrue(MPipeline.apply(check, again).containsKey("out"));

        // a range that is not empty runs
        cleanDir(name);
        final Config next = Config.load(configYaml.replace("2026-02-01T00:00:00Z", "2026-03-01T00:00:00Z"));
        Assertions.assertFalse(next.getState().skips());
        final TestPipeline moving = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        Assertions.assertTrue(MPipeline.applyRun(moving, next).containsKey(State.NAME));
        moving.run().waitUntilFinish();
        assertWritten(name, "2026-02-01T00:00:00Z", "2026-03-01T00:00:00Z");
        Assertions.assertEquals("2026-03-01T00:00:00Z", stored(name).getAsJsonObject("cursors").get("window").getAsString());
    }

    private static final String ROUTING_CHECK = """
            actions:
              - name: check
                module: mock
                failFast: false
                inputs: [input]
                waits: [out]
                parameters:
                  message: checked
                  fail: true
            """;

    /**
     * A step the commit covers that gives up on a record (failFast: false) sends it to the failure sinks and
     * goes on: the commit then refuses, and the job fails, since the next run would not read that record again.
     */
    @Test
    public void testRecordsRoutedToTheFailureSinksRefuseTheCommit() throws Exception {
        final String name = "failures";
        cleanDir(name);
        final String configYaml = config(name, "out, check", "2026-02-01T00:00:00Z") + ROUTING_CHECK;

        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        MPipeline.apply(pipeline, Config.load(configYaml));
        final String messages = messages(Assertions.assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish()));
        Assertions.assertTrue(messages.contains("the positions were not committed. 1 record was routed to the failure sinks"
                + " by the steps the commit covers (check: 1)"), messages);
        Assertions.assertTrue(messages.contains("system.state.onFailures: commit"), messages);
        Assertions.assertNull(stored(name));

        // a step that routes nothing does not hold the commit back
        cleanDir(name);
        run(Config.load(configYaml.replace("fail: true", "fail: false")), "DONE");
        Assertions.assertEquals("2026-02-01T00:00:00Z", stored(name).getAsJsonObject("cursors").get("window").getAsString());
    }

    /** onFailures: commit: the dead letter is replayed by other means, and the positions move on. */
    @Test
    public void testFailuresCanBeCommittedOver() throws Exception {
        final String name = "failures-commit";
        cleanDir(name);
        final String configYaml = config(name, "out, check", "2026-02-01T00:00:00Z")
                .replace("    waits: [out, check]\n", "    waits: [out, check]\n    onFailures: commit\n") + ROUTING_CHECK;
        final Config config = Config.load(configYaml);
        Assertions.assertTrue(config.getState().commitsOverFailures());

        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, config);
        PAssert.that(outputs.get(State.NAME).getCollection()).satisfies(envelopes -> {
            int count = 0;
            for(final MElement envelope : envelopes) {
                count++;
                Assertions.assertEquals("DONE", envelope.getPrimitiveValue("state"));
                final JsonObject payload = JsonParser.parseString(String.valueOf(envelope.getPrimitiveValue("payload"))).getAsJsonObject();
                Assertions.assertEquals(1, payload.getAsJsonObject("failures").get("check").getAsLong());
            }
            Assertions.assertEquals(1, count);
            return null;
        });
        pipeline.run().waitUntilFinish();
        Assertions.assertEquals("2026-02-01T00:00:00Z", stored(name).getAsJsonObject("cursors").get("window").getAsString());
    }

    /** The guard counts the steps the commit covers, and no other: a step outside state.waits is not its concern. */
    @Test
    public void testFailuresOfAStepTheCommitDoesNotCover() throws Exception {
        final String name = "failures-outside";
        cleanDir(name);
        run(Config.load(config(name, "out", "2026-02-01T00:00:00Z") + ROUTING_CHECK), "DONE");
        Assertions.assertEquals("2026-02-01T00:00:00Z", stored(name).getAsJsonObject("cursors").get("window").getAsString());
    }

    /** The counting itself, without a pipeline: what refuses, what does not, and what the result says. */
    @Test
    public void testCommitWithFailureCounts() throws Exception {
        final String name = "failure-counts";
        final Config config = Config.load(config(name, "out", "2026-02-01T00:00:00Z"));

        final IllegalStateException refused = Assertions.assertThrows(IllegalStateException.class,
                () -> StateCommit.commit(config.getState(), "job", STORE, Map.of("out", 2L, "upstream", 1L, "clean", 0L)));
        Assertions.assertTrue(refused.getMessage().contains("3 records were routed to the failure sinks by the steps the"
                + " commit covers (out: 2, upstream: 1)"), refused.getMessage());
        Assertions.assertNull(stored(name));

        // a count of zero is no failure
        Assertions.assertEquals("DONE", StateCommit.commit(config.getState(), "job", STORE, Map.of("clean", 0L)).getState());
        Assertions.assertNotNull(stored(name));

        // nothing to commit, nothing to refuse
        final Config empty = Config.load(config(name, "out", "2026-02-01T00:00:00Z"));
        Assertions.assertEquals("SKIPPED", StateCommit.commit(empty.getState(), "job", STORE, Map.of("out", 2L)).getState());
    }

    /**
     * commit: false: the run takes the range the positions give, the commit step completes without writing,
     * and the store is what it was. Failure records are not its concern either: there is no commit to refuse.
     */
    @Test
    public void testARunThatDoesNotCommit() throws Exception {
        final String name = "no-commit";
        cleanDir(name);
        final String configYaml = config(name, "out", "2026-02-01T00:00:00Z");
        run(Config.load(configYaml), "DONE");
        final long generation = generation(name);
        final String content = STORE.get(store(name));

        cleanDir(name);
        final Config rehearsal = Config.load(configYaml
                .replace("2026-02-01T00:00:00Z", "2026-03-01T00:00:00Z")
                .replace("    waits: [out]\n", "    waits: [out]\n    commit: false\n"));
        Assertions.assertFalse(rehearsal.getState().commits());
        run(rehearsal, "SKIPPED");
        assertWritten(name, "2026-02-01T00:00:00Z", "2026-03-01T00:00:00Z");
        Assertions.assertEquals(generation, generation(name));
        Assertions.assertEquals(content, STORE.get(store(name)));

        // the next run that commits takes the same range: nothing of the rehearsal was stored
        final Config next = Config.load(configYaml.replace("2026-02-01T00:00:00Z", "2026-03-01T00:00:00Z"));
        Assertions.assertEquals("2026-02-01T00:00:00Z", next.getState().getCursors().get("window").from());

        // a store that does not exist is not created, and a covered step that routes a record fails nothing
        final String fresh = "no-commit-fresh";
        cleanDir(fresh);
        run(Config.load(config(fresh, "out, check", "2026-02-01T00:00:00Z")
                .replace("    waits: [out, check]\n", "    waits: [out, check]\n    commit: false\n") + ROUTING_CHECK), "SKIPPED");
        assertWritten(fresh, "2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z");
        Assertions.assertNull(stored(fresh));
    }

    /**
     * A covered sink that is not fail-fast hands the handler to its Beam IO, which adds a failure collection of
     * its own: the commit counts it, and a run in which nothing is routed commits.
     */
    @Test
    public void testACoveredSinkThatIsNotFailFastCommitsWhenNothingIsRouted() throws Exception {
        final String name = "failures-io";
        cleanDir(name);
        final String configYaml = config(name, "out", "2026-02-01T00:00:00Z")
                .replace("    module: storage\n", "    module: storage\n    failFast: false\n");
        run(Config.load(configYaml), "DONE");
        assertWritten(name, "2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z");
        Assertions.assertEquals("2026-02-01T00:00:00Z", stored(name).getAsJsonObject("cursors").get("window").getAsString());
    }

    /**
     * The failure sinks of the pipeline (system.failure with union): every module routes through the one
     * handler of the pipeline, and a record is still counted under the step that gave up on it.
     */
    @Test
    public void testFailuresRoutedThroughTheFailureSinksOfThePipeline() throws Exception {
        final String name = "failures-union";
        cleanDir(name);
        final String configYaml = (config(name, "out, check", "2026-02-01T00:00:00Z") + ROUTING_CHECK)
                .replace("system:\n", """
                        system:
                          failure:
                            failFast: false
                            union: true
                            sinks:
                              - name: dead_letter
                                module: storage
                                parameters:
                                  output: %s/%s/dead_letter/failed
                                  format: json
                                  suffix: .json
                                  numShards: 1
                        """.formatted(BASE_DIR, name));

        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        MPipeline.apply(pipeline, Config.load(configYaml));
        final String messages = messages(Assertions.assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish()));
        Assertions.assertTrue(messages.contains("1 record was routed to the failure sinks by the steps the commit covers (check: 1)"), messages);
        Assertions.assertNull(stored(name));

        // nothing routed: the sink, which is not fail-fast here either, and the check go through, and the run commits
        cleanDir(name);
        run(Config.load(configYaml.replace("fail: true", "fail: false")), "DONE");
        Assertions.assertEquals("2026-02-01T00:00:00Z", stored(name).getAsJsonObject("cursors").get("window").getAsString());
    }

    private static BadRecord bad(final String record) {
        return BadRecord.builder()
                .setRecord(BadRecord.Record.builder().setHumanReadableJsonRecord(record).build())
                .setFailure(BadRecord.Failure.builder().setDescription("given up on").build())
                .build();
    }

    /**
     * Covered steps that work in windows and under triggers of their own: their failure records are counted
     * together all the same, once each, whatever the step fires on.
     */
    @Test
    public void testFailuresOfStepsWithTriggersOfTheirOwn() throws Exception {
        final String name = "failures-triggers";
        cleanDir(name);
        final Config config = Config.load(config(name, "out", "2026-02-01T00:00:00Z"));

        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Coder<BadRecord> coder = BadRecord.getCoder(pipeline);
        final PCollection<BadRecord> plain = pipeline
                .apply("Plain", Create.of(bad("a"), bad("b")).withCoder(coder));
        final PCollection<BadRecord> triggered = pipeline
                .apply("Triggered", Create.of(bad("c"), bad("d"), bad("e")).withCoder(coder))
                .apply("Windowed", Window.<BadRecord>into(FixedWindows.of(Duration.standardMinutes(1)))
                        .triggering(Repeatedly.forever(AfterPane.elementCountAtLeast(1)))
                        .discardingFiredPanes()
                        .withAllowedLateness(Duration.ZERO));

        pipeline.begin().apply(State.NAME, new StateCommit(config.getState(), "job", List.of(),
                Map.of("first", List.of(plain), "second", List.of(triggered))));
        final String messages = messages(Assertions.assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish()));
        Assertions.assertTrue(messages.contains("5 records were routed to the failure sinks by the steps the commit covers"
                + " (first: 2, second: 3)"), messages);
        Assertions.assertNull(stored(name));
    }

}
