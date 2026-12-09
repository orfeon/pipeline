package com.mercari.solution.config;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.mercari.solution.util.TemplateUtil;
import com.mercari.solution.util.cloud.VersionedObjectStore;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/**
 * {@code utils.storage} in args values: a value kept in an object between runs is read once when the config
 * is loaded, together with the generation a later conditional write needs. The objects are in the in-process
 * store ({@code memory://}); each test uses paths of its own, as the tests run in parallel.
 */
public class ConfigArgsStorageTest {

    private static final VersionedObjectStore.MemoryStore STORE = VersionedObjectStore.memory();

    private static String config(final String path) {
        return """
                system:
                  args:
                    statePath: "%s"
                    from: "${utils.storage.read('${args.statePath}', '2026-01-01T00:00:00Z')}"
                    fromGeneration: "${utils.storage.generation('${args.statePath}')}"
                    until: "${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}"
                sources:
                  - name: input
                    module: create
                    parameters:
                      type: element
                      schema:
                        fields:
                          - {name: from, type: string}
                          - {name: generation, type: string}
                      elements:
                        - {from: "${args.from}", generation: "${args.fromGeneration}"}
                sinks:
                  - name: out
                    module: debug
                    inputs: [input]
                """.formatted(path);
    }

    private static Config parse(final String config, final Map<String, String> args) {
        return Config.parse(config, null, Config.Format.yaml, args, Map.of());
    }

    private static JsonObject element(final Config config) {
        return config.getSources().getFirst().getParameters().getAsJsonArray("elements").get(0).getAsJsonObject();
    }

    private static JsonObject declaredArgs(final String content) {
        return JsonParser.parseString(content).getAsJsonObject().getAsJsonObject("system").getAsJsonObject("args");
    }

    @Test
    public void testFirstRunTakesTheDefaultAndGenerationZero() {
        final Config config = parse(config("memory://args-storage/first-run"), Map.of());
        Assertions.assertEquals("2026-01-01T00:00:00Z", element(config).get("from").getAsString());
        // 0: the object does not exist, and a write conditioned on it is "create only"
        Assertions.assertEquals("0", element(config).get("generation").getAsString());
        // the other utils functions are still there next to utils.storage
        Assertions.assertTrue(config.getSources().getFirst().getArgs().get("until").endsWith(":00Z"),
                config.getSources().getFirst().getArgs()::toString);
    }

    @Test
    public void testReadsTheObjectAndItsGeneration() {
        final String path = "memory://args-storage/existing";
        STORE.put(path, "2026-03-01T00:00:00Z");
        final long generation = STORE.put(path, "2026-03-01T01:00:00Z\n");

        final Config config = parse(config(path), Map.of());
        // surrounding white space is not part of the value: a file written by hand ends with a newline
        Assertions.assertEquals("2026-03-01T01:00:00Z", element(config).get("from").getAsString());
        Assertions.assertEquals(String.valueOf(generation), element(config).get("generation").getAsString());
    }

    /**
     * What the load read is written into the config text: another process that loads that text (a launched
     * job) runs with the same position and the same generation, whatever happened to the object since.
     */
    @Test
    public void testResolvedValuesAreKeptInTheContent() {
        final String path = "memory://args-storage/content";
        final long generation = STORE.put(path, "100");

        final Config config = parse(config(path), Map.of());
        Assertions.assertEquals("100", declaredArgs(config.getContent()).get("from").getAsString(), config.getContent());
        Assertions.assertEquals(String.valueOf(generation),
                declaredArgs(config.getContent()).get("fromGeneration").getAsString(), config.getContent());
        Assertions.assertEquals(config.getContent(), config.getLaunchContent());

        STORE.put(path, "200");
        final Config launched = parse(config.getLaunchContent(), Map.of());
        Assertions.assertEquals("100", element(launched).get("from").getAsString());
        Assertions.assertEquals(String.valueOf(generation), element(launched).get("generation").getAsString());
    }

    /** read and generation come from one read of the object, whichever is asked first and whatever happens in between. */
    @Test
    public void testContentAndGenerationAreThoseOfOneRead() {
        final String path = "memory://args-storage/one-read";
        final long generation = STORE.put(path, "a");

        final ArgsStorage storage = new ArgsStorage();
        Assertions.assertEquals(String.valueOf(generation), storage.generation(path));
        STORE.put(path, "b");
        Assertions.assertEquals("a", storage.read(path));
        Assertions.assertEquals("a", storage.read(path, "default"));
        Assertions.assertEquals(String.valueOf(generation), storage.generation(path));

        // the next load sees the new object
        Assertions.assertEquals("b", new ArgsStorage().read(path));
    }

    /** An arg passed at load wins over the declaration, as for any arg: the object is not read for it. */
    @Test
    public void testArgPassedAtLoadIsNotRead() {
        final String path = "memory://args-storage/override";
        STORE.put(path, "2026-03-01T00:00:00Z");
        final Config config = parse(config(path), Map.of("from", "2026-02-01T00:00:00Z"));
        Assertions.assertEquals("2026-02-01T00:00:00Z", element(config).get("from").getAsString());
    }

    @Test
    public void testMissingObjectWithoutDefaultIsAnError() {
        final String config = """
                system:
                  args:
                    from: "${utils.storage.read('memory://args-storage/missing')}"
                sources:
                  - name: input
                    module: create
                    parameters:
                      type: element
                      schema: {fields: [{name: from, type: string}]}
                      elements: [{from: "${args.from}"}]
                """;
        final RuntimeException e = Assertions.assertThrows(RuntimeException.class, () -> parse(config, Map.of()));
        Assertions.assertTrue(e.getMessage().contains("memory://args-storage/missing does not exist"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("second argument"), e.getMessage());
    }

    /**
     * The content is read into the config text, where module templates evaluate it again, and the object is
     * not always written by the config's author: anything but a plain value is refused, without being quoted.
     */
    @Test
    public void testContentMustBeAPlainValue() {
        for(final String content : new String[] {
                "${utils.gcp.accessToken()}", "<#assign x=1>", "a'b", "a\"b", "a\\b", "{\"until\": 1}"}) {
            final String path = "memory://args-storage/not-plain";
            STORE.put(path, content);
            final ArgsStorage storage = new ArgsStorage();
            final IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> storage.read(path, "default"), content);
            Assertions.assertTrue(e.getMessage().contains("must be a plain value"), e.getMessage());
            Assertions.assertFalse(e.getMessage().contains(content), e.getMessage());
            // the generation alone is not content
            Assertions.assertNotEquals("0", storage.generation(path));
        }
    }

    @Test
    public void testLargeObjectIsRefused() {
        final String path = "memory://args-storage/large";
        STORE.put(path, "1".repeat(ArgsStorage.MAX_BYTES + 1));
        final IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> new ArgsStorage().read(path));
        Assertions.assertTrue(e.getMessage().contains((ArgsStorage.MAX_BYTES + 1) + " bytes"), e.getMessage());

        STORE.put(path, "1".repeat(ArgsStorage.MAX_BYTES));
        Assertions.assertEquals(ArgsStorage.MAX_BYTES, new ArgsStorage().read(path).length());
    }

    /** A file of the machine that loads the config (a server that validates configs it did not write) is out of reach. */
    @Test
    public void testOnlyCloudStoragePathsAreRead() {
        for(final String path : new String[] {"/etc/hostname", "C:\\Windows\\win.ini", "file:///etc/hostname", "pom.xml", "s3://bucket/key"}) {
            final ArgsStorage storage = new ArgsStorage();
            Assertions.assertThrows(IllegalArgumentException.class, () -> storage.read(path), path);
            Assertions.assertThrows(IllegalArgumentException.class, () -> storage.read(path, "default"), path);
            Assertions.assertThrows(IllegalArgumentException.class, () -> storage.generation(path), path);
        }
        Assertions.assertThrows(IllegalArgumentException.class, () -> new ArgsStorage().read(null, "default"));
    }

    /** gs://bucket and gs://bucket/ name no object: said before anything is read. */
    @Test
    public void testPathMustNameAnObject() {
        for(final String path : new String[] {"gs://example-bucket", "gs://example-bucket/", "gs:///object", "memory://"}) {
            final ArgsStorage storage = new ArgsStorage();
            final IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> storage.read(path, "default"), path);
            Assertions.assertTrue(e.getMessage().contains("must name an object"), e.getMessage());
            Assertions.assertThrows(IllegalArgumentException.class, () -> storage.generation(path), path);
        }
    }

    private static final String IMPORTED_MODULES = """
            sources:
              - name: imported_input
                module: create
                parameters:
                  type: element
                  schema: {fields: [{name: from, type: string}]}
                  elements: [{from: "${args.from}"}]
            sinks:
              - name: imported_out
                module: debug
                inputs: [imported_input]
            """;

    private static String importing(final Path dir, final String file, final String args) {
        return """
                system:
                %s  imports:
                    - base: "%s/"
                      files: ["%s"]
                """.formatted(args, dir.toString().replace('\\', '/'), file);
    }

    /**
     * The job that runs a launched config loads its imports again: an object read by an imported config's
     * args would be read a second time, after the launcher froze the position. It is refused there; the
     * importing config's args, read once, are the imported config's too.
     */
    @Test
    public void testNotAvailableInAnImportedConfig() throws Exception {
        final Path dir = Path.of("target/config-args-storage-test");
        Files.createDirectories(dir);
        final String path = "memory://args-storage/imported";
        STORE.put(path, "2026-03-01T00:00:00Z");

        Files.writeString(dir.resolve("reads.yaml"), """
                system:
                  args:
                    from: "${utils.storage.read('%s', '2026-01-01T00:00:00Z')}"
                """.formatted(path) + IMPORTED_MODULES);
        final RuntimeException e = Assertions.assertThrows(RuntimeException.class,
                () -> parse(importing(dir, "reads.yaml", ""), Map.of()));
        final StringBuilder messages = new StringBuilder();
        for(Throwable t = e; t != null; t = t.getCause()) {
            messages.append(t.getMessage()).append('\n');
        }
        Assertions.assertTrue(messages.toString().contains("args.from: utils.storage is not available in a config"
                + " read through system.imports"), messages.toString());

        // read by the importing config: one read, whose value the imported modules get
        Files.writeString(dir.resolve("uses.yaml"), IMPORTED_MODULES);
        final String args = """
                  args:
                    from: "${utils.storage.read('%s', '2026-01-01T00:00:00Z')}"
                """.formatted(path);
        final Config config = parse(importing(dir, "uses.yaml", args), Map.of());
        Assertions.assertEquals("2026-03-01T00:00:00Z", element(config).get("from").getAsString());
        // ... and what a launcher hands over holds the value, not the read
        Assertions.assertEquals("2026-03-01T00:00:00Z", declaredArgs(config.getLaunchContent()).get("from").getAsString());

        // an imported config whose declaration is overridden by the importing config's arg does not read either
        final Config overridden = parse(importing(dir, "reads.yaml", args), Map.of());
        Assertions.assertEquals("2026-03-01T00:00:00Z", element(overridden).get("from").getAsString());
    }

    /**
     * utils.storage exists in args values only. A template a module evaluates per record does not have it,
     * while the functions every template has are not hidden by it.
     */
    @Test
    public void testNotAvailableOutsideArgs() {
        STORE.put("memory://args-storage/outside", "x");
        Assertions.assertThrows(RuntimeException.class, () -> TemplateUtil.executeStrictTemplate(
                "${utils.storage.read('memory://args-storage/outside', 'default')}", Map.of()));
        Assertions.assertEquals("ba", TemplateUtil.executeStrictTemplate("${utils.string.reverse('ab')}", Map.of()));
    }

}
