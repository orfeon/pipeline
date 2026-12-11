package com.mercari.solution.config;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.mercari.solution.util.cloud.VersionedObjectStore;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * {@code system.state} at config load: the store is read once, each cursor gets its range, and
 * {@code ${state.<cursor>.from}} / {@code ${state.<cursor>.until}} become literals of the config. The store
 * objects are in the in-process store ({@code memory://}); each test uses a path of its own, as the tests run
 * in parallel.
 */
public class ConfigStateTest {

    private static final VersionedObjectStore.MemoryStore STORE = VersionedObjectStore.memory();

    private static final String MODULES = """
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
            sinks:
              - name: out
                module: debug
                inputs: [input]
            """;

    private static String config(final String store, final String cursor) {
        return """
                system:
                  state:
                    store: "%s"
                    waits: [out]
                    cursors:
                      window:
                %s
                """.formatted(store, cursor.indent(8).stripTrailing()) + MODULES;
    }

    private static String timestampCursor(final String next) {
        return """
                initial: "2026-01-01T00:00:00Z"
                next: "%s"
                """.formatted(next);
    }

    private static Config parse(final String config) {
        return Config.parse(config, null, Config.Format.yaml, Map.of(), Map.of());
    }

    private static JsonObject element(final Config config) {
        return config.getSources().getFirst().getParameters().getAsJsonArray("elements").get(0).getAsJsonObject();
    }

    private static String document(final String cursors) {
        return "{\"version\":1,\"cursors\":" + cursors + ",\"run\":{\"id\":\"earlier\",\"jobName\":\"job-1\"}}";
    }

    private static String messages(final Throwable e) {
        final StringBuilder messages = new StringBuilder();
        for(Throwable t = e; t != null; t = t.getCause()) {
            messages.append(t.getMessage()).append('\n');
        }
        return messages.toString();
    }

    private static String failure(final String config) {
        return messages(Assertions.assertThrows(RuntimeException.class, () -> parse(config)));
    }

    @Test
    public void testFirstRunStartsFromInitial() {
        final Config config = parse(config("memory://config-state/first-run",
                timestampCursor("${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}")));

        final State state = config.getState();
        Assertions.assertNotNull(state);
        // 0: there is no object, and the commit is "create only"
        Assertions.assertEquals(VersionedObjectStore.NOT_EXISTS, state.getGeneration());
        final State.Range range = state.getCursors().get("window");
        Assertions.assertEquals("2026-01-01T00:00:00Z", range.from());
        Assertions.assertTrue(range.until().endsWith(":00Z"), range.until());
        Assertions.assertTrue(Instant.parse(range.until()).isBefore(Instant.now()));
        Assertions.assertTrue(range.moved());

        // the modules see two literals
        Assertions.assertEquals("2026-01-01T00:00:00Z", element(config).get("from").getAsString());
        Assertions.assertEquals(range.until(), element(config).get("until").getAsString());
        Assertions.assertEquals(List.of("out"), state.getWaits());
        // nothing is written by a load
        Assertions.assertNull(STORE.get("memory://config-state/first-run"));
    }

    @Test
    public void testStartsFromTheCommittedPosition() {
        final String store = "memory://config-state/committed";
        STORE.put(store, document("{\"window\":\"2026-03-01T00:00:00Z\"}"));
        final long generation = STORE.put(store, document("{\"window\":\"2026-03-01T01:00:00Z\"}"));

        final Config config = parse(config(store, timestampCursor("2026-03-01T02:00:00Z")));
        Assertions.assertEquals(generation, config.getState().getGeneration());
        Assertions.assertEquals("2026-03-01T01:00:00Z", element(config).get("from").getAsString());
        Assertions.assertEquals("2026-03-01T02:00:00Z", element(config).get("until").getAsString());

        // without an env-derived arg too, what another process is given keeps the placeholders
        Assertions.assertTrue(config.getLaunchContent().contains("${state.window.from}"), config.getLaunchContent());
        Assertions.assertFalse(config.getContent().contains("${state.window.from}"), config.getContent());

        // two loads are two runs: each has an id of its own
        Assertions.assertNotEquals(config.getState().getRunId(),
                parse(config(store, timestampCursor("2026-03-01T02:00:00Z"))).getState().getRunId());
    }

    /** A position can be computed from the one before it, not only from the clock. */
    @Test
    public void testNextReadsThePositionBeforeIt() {
        final String store = "memory://config-state/next-from";
        final String cursor = """
                type: integer
                initial: 0
                next: "${(from?number + 1000)?c}"
                """;
        Assertions.assertEquals("1000", element(parse(config(store, cursor))).get("until").getAsString());

        STORE.put(store, document("{\"window\":\"41000\"}"));
        final Config config = parse(config(store, cursor));
        Assertions.assertEquals("41000", element(config).get("from").getAsString());
        Assertions.assertEquals("42000", element(config).get("until").getAsString());
    }

    /** Args are resolved first: the store path and the next position can be built from them. */
    @Test
    public void testArgsReachTheState() {
        final String config = """
                system:
                  args:
                    bucket: memory://config-state
                    until: "2026-02-01T00:00:00Z"
                  state:
                    store: "${args.bucket}/args.json"
                    waits: [out]
                    cursors:
                      window:
                        initial: "2026-01-01T00:00:00Z"
                        next: "${args.until}"
                """ + MODULES;
        final Config parsed = Config.parse(config, null, Config.Format.yaml, Map.of("until", "2026-02-02T00:00:00Z"), Map.of());
        Assertions.assertEquals("memory://config-state/args.json", parsed.getState().getStore());
        // an arg passed at load wins, as everywhere
        Assertions.assertEquals("2026-02-02T00:00:00Z", element(parsed).get("until").getAsString());
    }

    @Test
    public void testArgsCannotReadTheState() {
        final String config = """
                system:
                  args:
                    lower: "${state.window.from}"
                  state:
                    store: memory://config-state/args-read-state.json
                    waits: [out]
                    cursors:
                      window:
                        initial: "2026-01-01T00:00:00Z"
                        next: "2026-02-01T00:00:00Z"
                """ + MODULES;
        final String messages = failure(config);
        Assertions.assertTrue(messages.contains("args.lower reads ${state.*}"), messages);

        // an arg passed at load is an arg too, and is told the same
        final String declared = config.replace("${state.window.from}", "2026-01-01T00:00:00Z");
        final RuntimeException e = Assertions.assertThrows(RuntimeException.class,
                () -> Config.parse(declared, null, Config.Format.yaml, Map.of("lower", "${state.window.from}"), Map.of()));
        Assertions.assertTrue(messages(e).contains("args.lower reads ${state.*}"), messages(e));
    }

    /**
     * Each position is within its limit, and all of them together may not be: a run must not store an object
     * the next load refuses as too large.
     */
    @Test
    public void testPositionsThatDoNotFitTheObject() {
        final String head = """
                system:
                  state:
                    store: memory://config-state/%s.json
                    waits: [out]
                    cursors:
                      window:
                        initial: "2026-01-01T00:00:00Z"
                        next: "2026-02-01T00:00:00Z"
                """;
        final StringBuilder cursors = new StringBuilder();
        for(int i = 0; i < 9; i++) {
            if(i == 2) {
                // two long cursors fit
                Assertions.assertTrue(parse(head.formatted("fits") + cursors + MODULES).getState().moved());
            }
            cursors.append("      long").append(i).append(":\n")
                    .append("        type: string\n")
                    .append("        initial: \"").append("a".repeat(4000)).append("\"\n")
                    .append("        next: \"").append("b".repeat(4000)).append("\"\n");
        }
        // nine do not: each is stored twice, as its position and as where the run started from
        final String messages = failure(head.formatted("too-large") + cursors + MODULES);
        Assertions.assertTrue(messages.contains("would hold"), messages);
        Assertions.assertTrue(messages.contains("the next run could not read it"), messages);
        Assertions.assertNull(STORE.get("memory://config-state/too-large.json"));
    }

    @Test
    public void testAPositionDoesNotMoveBack() {
        final String store = "memory://config-state/back";
        STORE.put(store, document("{\"window\":\"2026-03-01T00:00:00Z\"}"));
        final String messages = failure(config(store, timestampCursor("2026-02-28T23:00:00Z")));
        Assertions.assertTrue(messages.contains("system.state.cursors.window.next is 2026-02-28T23:00:00Z, which is before"), messages);

        // compared as instants, not as text: 09:00+09:00 is 00:00Z
        final Config same = parse(config(store, timestampCursor("2026-03-01T09:00:00+09:00")));
        Assertions.assertFalse(same.getState().getCursors().get("window").moved());
        Assertions.assertFalse(same.getState().moved());
        // the text of a position is used as it is written
        Assertions.assertEquals("2026-03-01T09:00:00+09:00", element(same).get("until").getAsString());
    }

    @Test
    public void testTypes() {
        final String date = """
                type: date
                initial: "2026-01-01"
                next: "2026-01-02"
                """;
        Assertions.assertTrue(parse(config("memory://config-state/date", date)).getState().moved());
        Assertions.assertTrue(failure(config("memory://config-state/date", date.replace("2026-01-02", "2026-01-02T00:00:00Z")))
                .contains("system.state.cursors.window.next is not a date"));

        // ordered as text
        final String text = """
                type: string
                initial: "batch-0009"
                next: "batch-0010"
                """;
        Assertions.assertTrue(parse(config("memory://config-state/text", text)).getState().moved());
        Assertions.assertTrue(failure(config("memory://config-state/text", text.replace("batch-0010", "batch-0001")))
                .contains("a run does not move a position back"));

        // a timestamp is the default, and what is not one says how to declare another type
        final String untyped = """
                initial: "2026-01-01"
                next: "2026-01-02"
                """;
        final String messages = failure(config("memory://config-state/untyped", untyped));
        Assertions.assertTrue(messages.contains("system.state.cursors.window.initial is not a timestamp"), messages);
        Assertions.assertTrue(messages.contains("unless its type says otherwise"), messages);

        Assertions.assertTrue(failure(config("memory://config-state/type", untyped + "type: number\n"))
                .contains("system.state.cursors.window.type must be one of timestamp, date, integer, string: number"));
    }

    /**
     * A position read from the store is spliced into the config text, and whoever can write the object is not
     * always who wrote the config: it is refused unless it is a plain value of the cursor's type, and it is
     * not quoted in the error.
     */
    @Test
    public void testStoredPositionIsHeldToTheRules() {
        final String cursor = timestampCursor("2026-03-01T02:00:00Z");

        final String store = "memory://config-state/rules";
        for(final String position : List.of(
                "${utils.secrets.get('x')}", "2026-01-01T00:00:00Z' OR '1'='1", "<#assign x=1>", "a\\\\b")) {
            STORE.put(store, document("{\"window\":\"" + position.replace("\\", "\\\\") + "\"}"));
            final String messages = failure(config(store, cursor));
            Assertions.assertTrue(messages.contains("must be a plain value"), messages);
            Assertions.assertFalse(messages.contains(position), messages);
        }

        STORE.put(store, document("{\"window\":\"yesterday\"}"));
        String messages = failure(config(store, cursor));
        Assertions.assertTrue(messages.contains("the position of cursor window stored in " + store + " is not a timestamp"), messages);
        Assertions.assertFalse(messages.contains("yesterday"), messages);

        STORE.put(store, document("{\"window\":\"" + "1".repeat(State.MAX_POSITION_BYTES + 1) + "\"}"));
        Assertions.assertTrue(failure(config(store, cursor)).contains("is larger than " + State.MAX_POSITION_BYTES + " bytes"));

        STORE.put(store, "2026-03-01T00:00:00Z");
        messages = failure(config(store, cursor));
        Assertions.assertTrue(messages.contains(store + " is not a state object"), messages);

        STORE.put(store, "{\"version\":2,\"cursors\":{\"window\":\"2026-03-01T00:00:00Z\"}}");
        Assertions.assertTrue(failure(config(store, cursor)).contains("is a state object of version 2"));

        // 1.5 is not version 1
        STORE.put(store, "{\"version\":1.5,\"cursors\":{\"window\":\"2026-03-01T00:00:00Z\"}}");
        Assertions.assertTrue(failure(config(store, cursor)).contains("its version is not a whole number"));

        STORE.put(store, "{\"version\":1,\"cursors\":{\"window\":{\"at\":\"2026-03-01T00:00:00Z\"}}}");
        Assertions.assertTrue(failure(config(store, cursor)).contains("the position of cursor window is not a value"));

        STORE.put(store, document("{\"window\":\"" + "x".repeat(State.MAX_DOCUMENT_BYTES) + "\"}"));
        Assertions.assertTrue(failure(config(store, cursor)).contains("is larger than " + State.MAX_DOCUMENT_BYTES + " bytes"));
    }

    /** A cursor added to a config starts from its initial position; one the config no longer declares is kept. */
    @Test
    public void testCursorsOfTheStoreThisConfigDoesNotDeclare() {
        final String store = "memory://config-state/carried";
        STORE.put(store, document("{\"other\":\"2026-02-01T00:00:00Z\"}"));

        final State state = parse(config(store, timestampCursor("2026-03-01T02:00:00Z"))).getState();
        Assertions.assertEquals("2026-01-01T00:00:00Z", state.getCursors().get("window").from());

        final String written = new String(state.document("job-2", Instant.parse("2026-03-01T02:10:00Z")), StandardCharsets.UTF_8);
        final JsonObject json = JsonParser.parseString(written).getAsJsonObject();
        Assertions.assertEquals(1, json.get("version").getAsInt());
        Assertions.assertEquals("2026-03-01T02:00:00Z", json.getAsJsonObject("cursors").get("window").getAsString());
        Assertions.assertEquals("2026-02-01T00:00:00Z", json.getAsJsonObject("cursors").get("other").getAsString());
        final JsonObject run = json.getAsJsonObject("run");
        Assertions.assertEquals(state.getRunId(), run.get("id").getAsString());
        Assertions.assertEquals("job-2", run.get("jobName").getAsString());
        Assertions.assertEquals("2026-01-01T00:00:00Z", run.getAsJsonObject("from").get("window").getAsString());
        Assertions.assertEquals("2026-03-01T02:10:00Z", run.get("committedAt").getAsString());

        // and it reads back as what was written
        final State.Document document = State.parseDocument(written);
        Assertions.assertEquals(Map.of("window", "2026-03-01T02:00:00Z", "other", "2026-02-01T00:00:00Z"), document.cursors());
        Assertions.assertEquals(state.getRunId(), document.runId());
        Assertions.assertEquals("job-2", document.jobName());
    }

    /** Only the exact names are placeholders; a misspelt one is an error and not left for a module to stumble on. */
    @Test
    public void testUnknownPlaceholders() {
        final String cursor = timestampCursor("2026-03-01T02:00:00Z");
        final String config = config("memory://config-state/placeholders", cursor);

        String messages = failure(config.replace("${state.window.until}", "${state.windows.until}"));
        Assertions.assertTrue(messages.contains("system.state has no value for ${state.windows.until}"), messages);
        Assertions.assertTrue(messages.contains("The cursors are window"), messages);

        messages = failure(config.replace("${state.window.until}", "${state.window.to}"));
        Assertions.assertTrue(messages.contains("system.state has no value for ${state.window.to}"), messages);

        // a template of a module's own that happens to read a field called state is not the state's
        final Config other = parse(config.replace("${state.window.until}", "${state.code}"));
        Assertions.assertEquals("${state.code}", element(other).get("until").getAsString());
    }

    /**
     * The config handed to another process keeps the declaration and the placeholders: the process that runs
     * it reads the store itself, so the generation its commit is conditioned on is the one it started from.
     */
    @Test
    public void testLaunchContentIsNotResolved() {
        final String store = "memory://config-state/launch";
        STORE.put(store, document("{\"window\":\"2026-03-01T00:00:00Z\"}"));
        final String config = """
                system:
                  args:
                    lag: "-5"
                    task: "${env.MPIPELINE_ENV_TASK!'0'}"
                  state:
                    store: "%s"
                    waits: [out]
                    cursors:
                      window:
                        initial: "2026-01-01T00:00:00Z"
                        next: "${utils.datetime.currentTimestamp(${args.lag}, 'MINUTES', 'MINUTES')}"
                """.formatted(store) + MODULES;

        for(final Map<String, String> env : List.of(Map.<String, String>of(), Map.of("MPIPELINE_ENV_TASK", "3"))) {
            final Config parsed = Config.parse(config, null, Config.Format.yaml, Map.of(), env);
            // what this process resolved
            final JsonObject content = JsonParser.parseString(parsed.getContent()).getAsJsonObject();
            Assertions.assertEquals("2026-03-01T00:00:00Z", content.getAsJsonArray("sources").get(0).getAsJsonObject()
                    .getAsJsonObject("parameters").getAsJsonArray("elements").get(0).getAsJsonObject().get("from").getAsString());

            // what another process is given
            final JsonObject launch = JsonParser.parseString(parsed.getLaunchContent()).getAsJsonObject();
            final JsonObject launched = launch.getAsJsonArray("sources").get(0).getAsJsonObject()
                    .getAsJsonObject("parameters").getAsJsonArray("elements").get(0).getAsJsonObject();
            Assertions.assertEquals("${state.window.from}", launched.get("from").getAsString());
            Assertions.assertEquals("${state.window.until}", launched.get("until").getAsString());
            // an arg this process can settle is settled, the next position is not
            Assertions.assertEquals("${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}", launch.getAsJsonObject("system")
                    .getAsJsonObject("state").getAsJsonObject("cursors").getAsJsonObject("window").get("next").getAsString());

            // and that process resolves it as this one did
            final Config again = Config.parse(parsed.getLaunchContent(), null, Config.Format.json, Map.of(), env);
            Assertions.assertEquals("2026-03-01T00:00:00Z", element(again).get("from").getAsString());
            Assertions.assertEquals(parsed.getState().getGeneration(), again.getState().getGeneration());
        }
    }

    /**
     * The state belongs to the config that is run. A config it imports does not declare one — it can be shared
     * by several pipelines — and its modules take the ranges of the importing config.
     */
    @Test
    public void testImports() throws Exception {
        final Path dir = Path.of("target/config-state-test");
        Files.createDirectories(dir);
        final String state = """
                  state:
                    store: memory://config-state/imports.json
                    waits: [out]
                    cursors:
                      window:
                        initial: "2026-01-01T00:00:00Z"
                        next: "2026-02-01T00:00:00Z"
                """;
        final String imports = """
                  imports:
                    - base: "%s/"
                      files: ["%s"]
                """;
        final String base = dir.toString().replace('\\', '/');

        Files.writeString(dir.resolve("modules.yaml"), MODULES);
        final Config config = parse("system:\n" + state + imports.formatted(base, "modules.yaml"));
        Assertions.assertEquals("2026-01-01T00:00:00Z", element(config).get("from").getAsString());
        Assertions.assertEquals("2026-02-01T00:00:00Z", element(config).get("until").getAsString());

        Files.writeString(dir.resolve("declares.yaml"), "system:\n" + state + MODULES);
        final String messages = failure("system:\n" + imports.formatted(base, "declares.yaml"));
        Assertions.assertTrue(messages.contains("system.state is declared by the config that is run"), messages);
    }

    /**
     * Tasks sharing a config each load it: each would take a range of its own clock and commit it without
     * knowing whether the others are done.
     */
    @Test
    public void testRefusedInAJobOfSeveralTasks() {
        final String config = config("memory://config-state/tasks", timestampCursor("2026-02-01T00:00:00Z"));
        for(final String name : List.of("BATCH_TASK_COUNT", "CLOUD_RUN_TASK_COUNT", "AWS_BATCH_JOB_ARRAY_SIZE")) {
            final RuntimeException e = Assertions.assertThrows(RuntimeException.class,
                    () -> Config.parse(config, null, Config.Format.yaml, Map.of(), Map.of(name, "3")), name);
            Assertions.assertTrue(messages(e).contains("system.state cannot be used in a job that runs several tasks"
                    + " (this process is one of 3)"), messages(e));
            Assertions.assertNotNull(Config.parse(config, null, Config.Format.yaml, Map.of(), Map.of(name, "1")).getState());
        }
    }

    @Test
    public void testValidation() {
        final String cursor = timestampCursor("2026-02-01T00:00:00Z");

        // a file of the machine that loads the config must not be readable through it
        for(final String store : List.of("state/events.json", "/tmp/events.json", "file:///tmp/events.json")) {
            Assertions.assertTrue(failure(config(store, cursor))
                    .contains("system.state.store must be a Cloud Storage object (gs://bucket/object): " + store), store);
        }
        Assertions.assertTrue(failure(config("gs://bucket/", cursor)).contains("system.state.store must name an object"));

        final String config = config("memory://config-state/validation", cursor);
        Assertions.assertTrue(failure(config.replace("    waits: [out]\n", "")).contains("system.state.waits must not be empty"));
        Assertions.assertTrue(failure(config.replace("waits: [out]", "waits: [system.state]"))
                .contains("system.state.waits must not name system.state itself"));
        Assertions.assertTrue(failure(config.replace("      window:", "      my-window:"))
                .contains("system.state.cursors.my-window: a cursor name holds letters, digits and _ only"));
        Assertions.assertTrue(failure(config.replace("        initial: \"2026-01-01T00:00:00Z\"\n", ""))
                .contains("system.state.cursors.window.initial must not be empty"));
        Assertions.assertTrue(failure(config.replace("        next: \"2026-02-01T00:00:00Z\"\n", ""))
                .contains("system.state.cursors.window.next must not be empty"));
        Assertions.assertTrue(failure(config("memory://config-state/validation", timestampCursor("${utils.nosuch.now()}")))
                .contains("system.state.cursors.window.next could not be evaluated"));
        Assertions.assertTrue(failure(config.replace("""
                    cursors:
                      window:
                        initial: "2026-01-01T00:00:00Z"
                        next: "2026-02-01T00:00:00Z"
                """, "")).contains("system.state.cursors must not be empty"));

        // no state, no reading
        Assertions.assertNull(parse(MODULES.replace("${state.window.from}", "a").replace("${state.window.until}", "b")).getState());
    }

    /**
     * What the commit covers is told from the references of the config: the named steps and everything
     * upstream of them. A sink or an action outside is one that can fail after the positions moved.
     */
    @Test
    public void testCoverage() {
        final String config = """
                system:
                  state:
                    store: memory://config-state/coverage.json
                    waits: [load, second]
                    cursors:
                      window:
                        initial: "2026-01-01T00:00:00Z"
                        next: "2026-02-01T00:00:00Z"
                sources:
                  - name: input
                    module: create
                    parameters:
                      type: element
                      schema: {fields: [{name: id, type: string}]}
                      elements: [{id: "${state.window.from}"}]
                transforms:
                  - name: shaped
                    module: select
                    inputs: [input]
                    failFast: false
                    parameters:
                      select: [{name: id}]
                sinks:
                  - name: first
                    module: storage
                    inputs: [shaped]
                    parameters: {output: target/config-state-test/first, format: json}
                  - name: second
                    module: storage
                    inputs: [input]
                    parameters: {output: target/config-state-test/second, format: json}
                  - name: side
                    module: debug
                    inputs: [input]
                  - name: dropped
                    module: debug
                    inputs: [input]
                    ignore: true
                actions:
                  - name: load
                    module: mock
                    waits: [first]
                    parameters: {message: loaded}
                  - name: notify
                    module: mock
                    waits: [sinks.*]
                    parameters: {message: notified}
                  - name: marker
                    module: mock
                    waits: [system.state]
                    parameters: {message: committed}
                """;
        final Config parsed = parse(config);
        final State.Coverage coverage = parsed.getState().coverage(parsed);
        // naming the action that follows a sink covers the sink, and what feeds it
        Assertions.assertEquals(List.of("load", "second", "first", "input", "shaped"), coverage.waited());
        Assertions.assertEquals(List.of("side", "notify"), coverage.notWaited());
        Assertions.assertEquals(List.of("marker"), coverage.after());
        Assertions.assertEquals(List.of("shaped"), coverage.routing());

        final String report = String.join("\n", parsed.getState().describe(parsed));
        Assertions.assertTrue(report.contains("cursor window: from 2026-01-01T00:00:00Z until 2026-02-01T00:00:00Z"), report);
        Assertions.assertTrue(report.contains("not written yet"), report);
        Assertions.assertTrue(report.contains("the commit does NOT wait for: side, notify"), report);
        Assertions.assertTrue(report.contains("after the commit: marker"), report);

        final JsonObject json = parsed.getState().toJson(parsed);
        Assertions.assertFalse(json.get("exists").getAsBoolean());
        Assertions.assertEquals("2026-02-01T00:00:00Z", json.getAsJsonObject("cursors").getAsJsonObject("window").get("until").getAsString());
        Assertions.assertEquals(2, json.getAsJsonArray("notWaited").size());
    }

    private static String example(final String state, final String cursor) {
        return state + """
                sources:
                  - name: input
                    module: create
                    parameters:
                      type: element
                      schema: {fields: [{name: from, type: string}, {name: until, type: string}]}
                      elements: [{from: "${state.%s.from}", until: "${state.%s.until}"}]
                sinks:
                  - name: out
                    module: debug
                    inputs: [input]
                """.formatted(cursor, cursor);
    }

    /** Loads the config, checks the range it takes and commits it, as a run that succeeds does. */
    private static State run(final String config, final Map<String, String> args, final String from, final String until) throws Exception {
        final Config parsed = Config.parse(config, null, Config.Format.yaml, args, Map.of());
        Assertions.assertEquals(from, element(parsed).get("from").getAsString());
        Assertions.assertEquals(until, element(parsed).get("until").getAsString());
        if(!parsed.getState().skips()) {
            com.mercari.solution.module.StateCommit.commit(parsed.getState(), "job", STORE);
        }
        return parsed.getState();
    }

    /**
     * One partition per run (design §3.7): the position is the first day not processed yet, a run takes the
     * day at `from` and moves one day on, and it does not take a day that is not over. On such a day the
     * range is empty, and with onEmpty: skip the run does nothing instead of reading a partition that is
     * still being written.
     */
    @Test
    public void testOnePartitionPerRun() throws Exception {
        final String config = example("""
                system:
                  args:
                    today: "${utils.datetime.currentDate('UTC')}"
                  state:
                    store: memory://config-state/partition.json
                    waits: [out]
                    onEmpty: skip
                    cursors:
                      day:
                        type: date
                        initial: "2026-01-01"
                        next: "${utils.datetime.min(utils.datetime.plus(from, 1, 'DAYS'), '${args.today}')}"
                """, "day");

        Assertions.assertFalse(run(config, Map.of("today", "2026-01-03"), "2026-01-01", "2026-01-02").skips());
        Assertions.assertFalse(run(config, Map.of("today", "2026-01-03"), "2026-01-02", "2026-01-03").skips());
        // 2026-01-03 is not over: the position stays, and the run is skipped
        final State waiting = run(config, Map.of("today", "2026-01-03"), "2026-01-03", "2026-01-03");
        Assertions.assertTrue(waiting.skips());
        Assertions.assertTrue(String.join("\n", waiting.describe(Config.parse(config, null, Config.Format.yaml,
                Map.of("today", "2026-01-03"), Map.of()))).contains("a run is skipped (onEmpty: skip)"));
        // the next day it is
        Assertions.assertFalse(run(config, Map.of("today", "2026-01-04"), "2026-01-03", "2026-01-04").skips());

        // with the clock itself: long after, one day at a time
        final State now = Config.parse(config, null, Config.Format.yaml, Map.of(), Map.of()).getState();
        Assertions.assertEquals("2026-01-05", now.getCursors().get("day").until());
    }

    /**
     * A bounded catch-up (design §3.7): the clock, capped at a distance from the committed position, so that
     * a long outage is caught up in pieces.
     */
    @Test
    public void testBoundedCatchUp() throws Exception {
        final String config = example("""
                system:
                  args:
                    now: "${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}"
                  state:
                    store: memory://config-state/catch-up.json
                    waits: [out]
                    cursors:
                      window:
                        initial: "2026-01-01T00:00:00Z"
                        next: "${utils.datetime.min(utils.datetime.plus(from, 6, 'HOURS'), '${args.now}')}"
                """, "window");
        final Map<String, String> args = Map.of("now", "2026-01-01T15:00:00Z");

        run(config, args, "2026-01-01T00:00:00Z", "2026-01-01T06:00:00Z");
        run(config, args, "2026-01-01T06:00:00Z", "2026-01-01T12:00:00Z");
        run(config, args, "2026-01-01T12:00:00Z", "2026-01-01T15:00:00Z");
        // caught up: an empty range, which runs (onEmpty is not skip) and commits nothing
        final State caughtUp = run(config, args, "2026-01-01T15:00:00Z", "2026-01-01T15:00:00Z");
        Assertions.assertFalse(caughtUp.moved());
        Assertions.assertFalse(caughtUp.skips());

        // with the clock itself: six hours from the position, as the clock is far ahead
        final State now = Config.parse(config, null, Config.Format.yaml, Map.of(), Map.of()).getState();
        Assertions.assertEquals("2026-01-01T21:00:00Z", now.getCursors().get("window").until());
    }

    @Test
    public void testOnEmpty() {
        final String config = config("memory://config-state/on-empty", timestampCursor("2026-01-01T00:00:00Z"));
        // an empty range runs unless the state says otherwise
        Assertions.assertFalse(parse(config).getState().skips());
        Assertions.assertFalse(parse(config.replace("    waits: [out]\n", "    waits: [out]\n    onEmpty: run\n")).getState().skips());
        Assertions.assertTrue(parse(config.replace("    waits: [out]\n", "    waits: [out]\n    onEmpty: skip\n")).getState().skips());
        // a range that is not empty is never skipped
        Assertions.assertFalse(parse(config("memory://config-state/on-empty", timestampCursor("2026-02-01T00:00:00Z"))
                .replace("    waits: [out]\n", "    waits: [out]\n    onEmpty: skip\n")).getState().skips());
        Assertions.assertTrue(failure(config.replace("    waits: [out]\n", "    waits: [out]\n    onEmpty: fail\n"))
                .contains("system.state.onEmpty must be run or skip: fail"));
    }

    private static Config parse(final String config, final Map<String, String> args) {
        return Config.parse(config, null, Config.Format.yaml, args, Map.of());
    }

    private static String failure(final String config, final Map<String, String> args) {
        return messages(Assertions.assertThrows(RuntimeException.class, () -> parse(config, args)));
    }

    /** What the declaration says about the commit: whether the run commits, and what it does over failure records. */
    @Test
    public void testCommitAndOnFailures() {
        final String store = "memory://config-state/phase3";
        final String config = config(store, timestampCursor("2026-04-01T00:00:00Z"));

        final State defaults = parse(config).getState();
        Assertions.assertTrue(defaults.commits());
        Assertions.assertFalse(defaults.commitsOverFailures());
        final JsonObject json = defaults.toJson(parse(config));
        Assertions.assertTrue(json.get("commit").getAsBoolean());
        Assertions.assertEquals("refuse", json.get("onFailures").getAsString());

        final Config declared = parse(config.replace("    waits: [out]\n",
                "    waits: [out]\n    commit: false\n    onFailures: commit\n"));
        Assertions.assertFalse(declared.getState().commits());
        Assertions.assertTrue(declared.getState().commitsOverFailures());
        final JsonObject declaredJson = declared.getState().toJson(declared);
        Assertions.assertFalse(declaredJson.get("commit").getAsBoolean());
        Assertions.assertEquals("commit", declaredJson.get("onFailures").getAsString());
        Assertions.assertTrue(String.join("\n", declared.getState().describe(declared))
                .contains("the positions are NOT committed (commit: false)"));

        // decided at launch, as anything else of the config is: through an arg
        final String byArg = config.replace("    waits: [out]\n", "    waits: [out]\n    commit: \"${args.commit}\"\n");
        Assertions.assertFalse(parse(byArg, Map.of("commit", "false")).getState().commits());
        Assertions.assertTrue(parse(byArg, Map.of("commit", "true")).getState().commits());
        // a value that is neither is not read as one of them: a run that silently never commits takes the
        // same range, and a longer one, every time
        for(final String value : List.of("yes", "1", "False", "")) {
            Assertions.assertTrue(failure(byArg, Map.of("commit", value))
                    .contains("system.state.commit must be true or false: " + value), value);
        }
        Assertions.assertTrue(failure(config.replace("    waits: [out]\n", "    waits: [out]\n    commit: 0\n"))
                .contains("system.state.commit must be true or false: 0"));

        Assertions.assertTrue(failure(config.replace("    waits: [out]\n", "    waits: [out]\n    onFailures: ignore\n"))
                .contains("system.state.onFailures must be refuse or commit: ignore"));
    }

}
