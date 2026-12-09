package com.mercari.solution.module.action;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.mercari.solution.MPipeline;
import com.mercari.solution.config.Config;
import com.mercari.solution.module.Action;
import com.mercari.solution.module.IllegalModuleException;
import com.mercari.solution.module.MCollection;
import com.mercari.solution.module.MElement;
import com.mercari.solution.util.cloud.VersionedObjectStore;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * The storage action's conditional write ({@code ifGenerationMatch}), and the pattern it completes: a
 * position read into args when the config is loaded, and written back once the sinks are done, unless
 * another run wrote in between. The objects are in the in-process store ({@code memory://}); each test uses
 * paths of its own, as the tests run in parallel.
 */
public class StorageActionTest {

    private static final VersionedObjectStore.MemoryStore STORE = VersionedObjectStore.memory();

    private static StorageAction action(final String output, final String content, final String ifGenerationMatch) {
        final JsonObject parameters = new JsonObject();
        parameters.addProperty("output", output);
        if(content != null) {
            parameters.addProperty("content", content);
        }
        if(ifGenerationMatch != null) {
            parameters.addProperty("ifGenerationMatch", ifGenerationMatch);
        }
        final StorageAction action = new StorageAction();
        action.configure("commit", Action.Trigger.once, null, parameters, PipelineOptionsFactory.create(), null);
        action.setup();
        return action;
    }

    @Test
    public void testCreateOnly() throws Exception {
        final String path = "memory://storage-action/create-only";
        final ActionResult result = action(path, "first", "0").execute(List.of());
        Assertions.assertEquals("DONE", result.getState());
        Assertions.assertEquals(path, result.getJobId());
        Assertions.assertEquals("first", STORE.get(path));

        // the object exists now: a different content is refused and nothing is written
        final NonRetryableException e = Assertions.assertThrows(NonRetryableException.class,
                () -> action(path, "second", "0").execute(List.of()));
        Assertions.assertTrue(e.getMessage().contains("expected at generation 0"), e.getMessage());
        Assertions.assertEquals("first", STORE.get(path));
    }

    @Test
    public void testWritesWhileTheGenerationIsTheOneRead() throws Exception {
        final String path = "memory://storage-action/match";
        final long read = STORE.put(path, "100");

        final ActionResult result = action(path, "200", String.valueOf(read)).execute(List.of());
        Assertions.assertEquals("DONE", result.getState());
        Assertions.assertEquals("200", STORE.get(path));
        Assertions.assertTrue(result.getPayload().contains("generation: " + (read + 1)), result.getPayload());
    }

    /** Another run wrote after this one read: this one must not put the position back. */
    @Test
    public void testRefusesWhenAnotherWriterGotThereFirst() {
        final String path = "memory://storage-action/stale";
        final long read = STORE.put(path, "100");
        final long current = STORE.put(path, "300"); // the other run

        final NonRetryableException e = Assertions.assertThrows(NonRetryableException.class,
                () -> action(path, "200", String.valueOf(read)).execute(List.of()));
        Assertions.assertTrue(e.getMessage().contains("expected at generation " + read), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("is at generation " + current), e.getMessage());
        Assertions.assertEquals("300", STORE.get(path));
    }

    @Test
    public void testRefusesWhenTheObjectIsGone() {
        final String path = "memory://storage-action/gone";
        final long read = STORE.put(path, "100");
        STORE.delete(path);

        final NonRetryableException e = Assertions.assertThrows(NonRetryableException.class,
                () -> action(path, "200", String.valueOf(read)).execute(List.of()));
        Assertions.assertTrue(e.getMessage().contains("does not exist"), e.getMessage());
        Assertions.assertNull(STORE.get(path));
    }

    /**
     * A firing may be executed again after its write went through (a retried bundle, a request whose answer
     * was lost). The second execution finds the object at another generation, holding what it was going to
     * write: that is the write having happened, not a conflict.
     */
    @Test
    public void testExecutingAgainAfterTheWriteIsNotAConflict() throws Exception {
        final String path = "memory://storage-action/again";
        final long read = STORE.put(path, "100");

        final StorageAction action = action(path, "200", String.valueOf(read));
        action.execute(List.of());
        final ActionResult again = action.execute(List.of());
        Assertions.assertEquals("DONE", again.getState());
        Assertions.assertTrue(again.getPayload().contains("already written"), again.getPayload());
        Assertions.assertEquals("200", STORE.get(path));

        // an empty content (a marker) as well
        final String marker = "memory://storage-action/marker";
        action(marker, "", "0").execute(List.of());
        Assertions.assertEquals("DONE", action(marker, "", "0").execute(List.of()).getState());
    }

    @Test
    public void testWithoutTheConditionTheObjectIsOverwritten() throws Exception {
        // unchanged behaviour: output is a file path of the Beam file systems
        final Path file = Path.of("target/storage-action-test/plain.txt");
        Files.createDirectories(file.getParent());
        Files.writeString(file, "old", StandardCharsets.UTF_8);
        final ActionResult result = action(file.toString().replace('\\', '/'), "new", null).execute(List.of());
        Assertions.assertEquals("DONE", result.getState());
        Assertions.assertEquals("new", Files.readString(file, StandardCharsets.UTF_8));
    }

    @Test
    public void testConditionNeedsCloudStorage() {
        final IllegalModuleException local = Assertions.assertThrows(IllegalModuleException.class,
                () -> action("target/storage-action-test/local.txt", "x", "0"));
        Assertions.assertTrue(local.getMessage().contains("Cloud Storage only"), local.getMessage());

        // a templated path is only known when the action fires
        final StorageAction templated = action("${'target/storage-action-test'}/templated.txt", "x", "0");
        final NonRetryableException e = Assertions.assertThrows(NonRetryableException.class, () -> templated.execute(List.of()));
        Assertions.assertTrue(e.getMessage().contains("Cloud Storage only"), e.getMessage());
        Assertions.assertFalse(Files.exists(Path.of("target/storage-action-test/templated.txt")));
    }

    /** A path without an object name is said at assembly: when the action fires, every sink has written. */
    @Test
    public void testConditionNeedsAnObjectPath() {
        for(final String output : new String[] {"gs://example-bucket", "gs://example-bucket/", "memory://"}) {
            final IllegalModuleException e = Assertions.assertThrows(IllegalModuleException.class,
                    () -> action(output, "x", "0"), output);
            Assertions.assertTrue(e.getMessage().contains("output must name an object"), e.getMessage());
        }

        // a templated path is only known when the action fires
        final StorageAction templated = action("${'gs://example-bucket'}", "x", "0");
        final NonRetryableException e = Assertions.assertThrows(NonRetryableException.class, () -> templated.execute(List.of()));
        Assertions.assertTrue(e.getMessage().contains("output must name an object"), e.getMessage());
    }

    @Test
    public void testGenerationMustBeANonNegativeInteger() {
        for(final String generation : new String[] {"", "abc", "-1", "1.5"}) {
            final IllegalModuleException e = Assertions.assertThrows(IllegalModuleException.class,
                    () -> action("memory://storage-action/invalid", "x", generation), generation);
            Assertions.assertTrue(e.getMessage().contains("ifGenerationMatch must be a generation"), e.getMessage());
        }
        Assertions.assertEquals(0L, StorageAction.parseGeneration(" 0 "));
        Assertions.assertEquals(1733380000000000L, StorageAction.parseGeneration("1733380000000000"));
    }

    // ---- the pattern, end to end

    private static final String BASE_DIR = "target/storage-action-test/incremental";

    // A source bounded by the position read at load and an upper bound, a sink, and the commit of the upper
    // bound once every sink is done, on the condition that the position is still the one that was read.
    private static String incrementalConfig(final String statePath, final String until, final String dir) {
        return """
                system:
                  args:
                    statePath: "%s"
                    from: "${utils.storage.read('${args.statePath}', '0')}"
                    fromGeneration: "${utils.storage.generation('${args.statePath}')}"
                    until: "%s"
                sources:
                  - name: increment
                    module: create
                    parameters:
                      type: element
                      elements:
                        - {from: "${args.from}", until: "${args.until}"}
                    schema:
                      fields:
                        - {name: from, type: string}
                        - {name: until, type: string}
                sinks:
                  - name: store
                    module: storage
                    inputs: [increment]
                    parameters:
                      output: %s/from-${args.from}/data
                      format: json
                      suffix: .json
                      numShards: 1
                actions:
                  - name: commit
                    module: storage
                    waits: [sinks.*]
                    parameters:
                      output: ${args.statePath}
                      content: "${args.until}"
                      ifGenerationMatch: ${args.fromGeneration}
                """.formatted(statePath, until, dir);
    }

    private static void cleanDir(final String dir) throws IOException {
        final Path path = Path.of(dir);
        if(Files.exists(path)) {
            try(Stream<Path> walk = Files.walk(path)) {
                walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    // the records the sink wrote under the directory: one per run, holding the range the run read
    private static List<String> writtenLines(final String dir) throws IOException {
        try(Stream<Path> walk = Files.walk(Path.of(dir))) {
            final List<String> lines = new java.util.ArrayList<>();
            for(final Path file : walk.filter(Files::isRegularFile).toList()) {
                lines.addAll(Files.readAllLines(file, StandardCharsets.UTF_8).stream().filter(l -> !l.isBlank()).toList());
            }
            return lines;
        }
    }

    private static void assertRange(final String dir, final String from, final String until) throws IOException {
        final List<String> lines = writtenLines(dir);
        Assertions.assertEquals(1, lines.size(), lines::toString);
        final JsonObject range = JsonParser.parseString(lines.getFirst()).getAsJsonObject();
        Assertions.assertEquals(from, range.get("from").getAsString(), lines::toString);
        Assertions.assertEquals(until, range.get("until").getAsString(), lines::toString);
    }

    private static void run(final Config config) {
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, config);
        PAssert.that(outputs.get("commit").getCollection()).satisfies(envelopes -> {
            int count = 0;
            for(final MElement envelope : envelopes) {
                Assertions.assertEquals("DONE", envelope.getPrimitiveValue("state"));
                count++;
            }
            Assertions.assertEquals(1, count);
            return null;
        });
        pipeline.run().waitUntilFinish();
    }

    @Test
    public void testEachRunStartsWhereTheLastCommittedOneEnded() throws Exception {
        final String dir = BASE_DIR + "/runs";
        cleanDir(dir);
        final String statePath = "memory://storage-action/incremental-runs";

        // first run: no state yet, so the default position and "create only"
        final Config first = Config.load(incrementalConfig(statePath, "3", dir));
        Assertions.assertEquals("0", first.getActions().getFirst().getArgs().get("from"));
        Assertions.assertEquals("0", first.getActions().getFirst().getArgs().get("fromGeneration"));
        run(first);
        Assertions.assertEquals("3", STORE.get(statePath));
        assertRange(dir + "/from-0", "0", "3");

        // second run: from the committed position
        final Config second = Config.load(incrementalConfig(statePath, "8", dir));
        Assertions.assertEquals("3", second.getActions().getFirst().getArgs().get("from"));
        run(second);
        Assertions.assertEquals("8", STORE.get(statePath));
        assertRange(dir + "/from-3", "3", "8");
    }

    /**
     * Two runs loaded from the same position: the one that commits second finds the object changed and
     * fails, so the position is the first one's and is not put back.
     */
    @Test
    public void testOverlappingRunDoesNotMoveThePositionBack() throws Exception {
        final String dir = BASE_DIR + "/overlap";
        cleanDir(dir);
        final String statePath = "memory://storage-action/incremental-overlap";
        STORE.put(statePath, "3");

        final Config slow = Config.load(incrementalConfig(statePath, "5", dir));
        final Config fast = Config.load(incrementalConfig(statePath, "8", dir));
        run(fast);
        Assertions.assertEquals("8", STORE.get(statePath));

        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        MPipeline.apply(pipeline, slow);
        final RuntimeException e = Assertions.assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish());
        Assertions.assertTrue(String.valueOf(e).contains("Another writer changed it") || causeContains(e, "Another writer changed it"), String.valueOf(e));
        Assertions.assertEquals("8", STORE.get(statePath));
    }

    private static boolean causeContains(final Throwable e, final String text) {
        for(Throwable t = e; t != null; t = t.getCause()) {
            if(t.getMessage() != null && t.getMessage().contains(text)) {
                return true;
            }
        }
        return false;
    }

    /** The config handed to a launched job carries what the launcher read: the job does not read again. */
    @Test
    public void testLaunchedContentCommitsAgainstTheGenerationTheLauncherRead() throws Exception {
        final String dir = BASE_DIR + "/launched";
        cleanDir(dir);
        final String statePath = "memory://storage-action/incremental-launched";
        final long generation = STORE.put(statePath, "3");

        final Config launcher = Config.load(incrementalConfig(statePath, "5", dir));
        final JsonObject commit = JsonParser.parseString(launcher.getLaunchContent()).getAsJsonObject()
                .getAsJsonArray("actions").get(0).getAsJsonObject().getAsJsonObject("parameters");
        Assertions.assertEquals(String.valueOf(generation), commit.get("ifGenerationMatch").getAsString());
        Assertions.assertEquals("5", commit.get("content").getAsString());

        run(Config.parse(launcher.getLaunchContent(), null, Config.Format.json, Map.of()));
        Assertions.assertEquals("5", STORE.get(statePath));
        assertRange(dir + "/from-3", "3", "5");
    }

}
