package com.mercari.solution;

import com.mercari.solution.config.Config;
import com.mercari.solution.module.IllegalModuleException;
import com.mercari.solution.module.MCollection;
import org.apache.beam.sdk.testing.TestPipeline;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Map;
import java.util.stream.Stream;

/**
 * {@code waits: [sinks.*]}: every sink of the pipeline, for a step that has to follow all the writes
 * (a commit, a success marker). Uses storage sinks writing under target/ and the storage action.
 */
public class MPipelineWaitsAllSinksTest {

    private final transient TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);

    private static final String BASE_DIR = "target/mpipeline-waits-all-sinks-test";

    private static final String SOURCE_YAML = """
            sources:
              - name: input
                module: create
                parameters:
                  type: element
                  elements:
                    - {id: a}
                    - {id: b}
                schema:
                  fields:
                    - {name: id, type: string}
            """;

    private static String storageSink(final String name, final String dir, final String extra) {
        return """
                  - name: %s
                    module: storage
                    inputs: [input]
                %s    parameters:
                      output: %s/%s/data
                      format: json
                      suffix: .json
                      numShards: 1
                """.formatted(name, extra, dir, name);
    }

    private static String marker(final String dir) {
        return """
                actions:
                  - name: marker
                    module: storage
                    waits: [sinks.*]
                    parameters:
                      output: %s/_SUCCESS
                      content: done
                """.formatted(dir);
    }

    private static void cleanDir(final String dir) throws IOException {
        final Path path = Path.of(dir);
        if(Files.exists(path)) {
            try(Stream<Path> walk = Files.walk(path)) {
                walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    @Test
    public void testWaitsOnEverySink() throws Exception {
        final String dir = BASE_DIR + "/every";
        cleanDir(dir);
        final String configYaml = SOURCE_YAML + "sinks:\n"
                + storageSink("first", dir, "")
                + storageSink("second", dir, "")
                + marker(dir);

        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(configYaml));
        Assertions.assertTrue(outputs.containsKey("marker"), "outputs: " + outputs.keySet());
        pipeline.run().waitUntilFinish();

        Assertions.assertEquals("done", Files.readString(Path.of(dir, "_SUCCESS"), StandardCharsets.UTF_8));
        Assertions.assertTrue(Files.exists(Path.of(dir, "first", "data.json")));
        Assertions.assertTrue(Files.exists(Path.of(dir, "second", "data.json")));
    }

    /** The name is resolved whatever the order of the sections, and next to names given one by one. */
    @Test
    public void testWithOtherWaitsAndBeforeTheSinksInTheConfig() throws Exception {
        final String dir = BASE_DIR + "/order";
        cleanDir(dir);
        final String configYaml = """
                actions:
                  - name: marker
                    module: storage
                    waits: [prepare, sinks.*]
                    parameters:
                      output: %s/_SUCCESS
                      content: done
                  - name: prepare
                    module: mock
                    parameters:
                      message: prepared
                """.formatted(dir) + SOURCE_YAML + "sinks:\n" + storageSink("first", dir, "");

        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(configYaml));
        Assertions.assertTrue(outputs.containsKey("marker"), "outputs: " + outputs.keySet());
        pipeline.run().waitUntilFinish();
        Assertions.assertEquals("done", Files.readString(Path.of(dir, "_SUCCESS"), StandardCharsets.UTF_8));
    }

    /**
     * A sink that registers no result cannot be waited on. The name does not quietly wait on the other sinks
     * only: the error names the sink, and says what to do.
     */
    @Test
    public void testSinkWithoutResultIsAnErrorNamingIt() throws Exception {
        final String dir = BASE_DIR + "/no-result";
        final String configYaml = SOURCE_YAML + "sinks:\n"
                + storageSink("first", dir, "")
                + """
                  - name: log
                    module: debug
                    inputs: [input]
                """
                + marker(dir);

        final IllegalModuleException e = Assertions.assertThrows(
                IllegalModuleException.class, () -> MPipeline.apply(pipeline, Config.load(configYaml)));
        Assertions.assertTrue(e.getMessage().contains("log (module: debug)"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("register no result"), e.getMessage());
        Assertions.assertFalse(e.getMessage().contains("first (module"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("name: marker"), e.getMessage());
    }

    /** An ignored sink is not built, so it is not among "every sink". */
    @Test
    public void testIgnoredSinkIsNotWaitedOn() throws Exception {
        final String dir = BASE_DIR + "/ignored";
        cleanDir(dir);
        final String configYaml = SOURCE_YAML + "sinks:\n"
                + storageSink("first", dir, "")
                + """
                  - name: log
                    module: debug
                    inputs: [input]
                    ignore: true
                """
                + marker(dir);

        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(configYaml));
        Assertions.assertTrue(outputs.containsKey("marker"), "outputs: " + outputs.keySet());
        pipeline.run().waitUntilFinish();
        Assertions.assertEquals("done", Files.readString(Path.of(dir, "_SUCCESS"), StandardCharsets.UTF_8));
    }

    @Test
    public void testNoSinkIsAnError() throws Exception {
        final String configYaml = """
                actions:
                  - name: marker
                    module: mock
                    waits: [sinks.*]
                    parameters:
                      message: done
                """;
        final IllegalModuleException e = Assertions.assertThrows(
                IllegalModuleException.class, () -> MPipeline.apply(pipeline, Config.load(configYaml)));
        Assertions.assertTrue(e.getMessage().contains("there is no sink to wait on"), e.getMessage());
    }

    /** In a sink the name stands for the other sinks: one that is written last, after all the others. */
    @Test
    public void testSinkWaitingOnTheOtherSinks() throws Exception {
        final String dir = BASE_DIR + "/last";
        cleanDir(dir);
        final String configYaml = SOURCE_YAML + "sinks:\n"
                + storageSink("first", dir, "")
                + storageSink("last", dir, "    waits: [sinks.*]\n");

        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(configYaml));
        Assertions.assertTrue(outputs.containsKey("last"), "outputs: " + outputs.keySet());
        pipeline.run().waitUntilFinish();
        Assertions.assertTrue(Files.exists(Path.of(dir, "first", "data.json")));
        Assertions.assertTrue(Files.exists(Path.of(dir, "last", "data.json")));

        // the only sink has no other sink to wait on
        final String alone = SOURCE_YAML + "sinks:\n" + storageSink("last", dir, "    waits: [sinks.*]\n");
        final TestPipeline other = TestPipeline.create().enableAbandonedNodeEnforcement(false);
        final IllegalModuleException e = Assertions.assertThrows(
                IllegalModuleException.class, () -> MPipeline.apply(other, Config.load(alone)));
        Assertions.assertTrue(e.getMessage().contains("there is no other sink to wait on"), e.getMessage());
    }

    /** A sink fanned out over a wildcard input is one sink for the name, waited on through all its instances. */
    @Test
    public void testFannedOutSinkIsWaitedOn() throws Exception {
        final String dir = BASE_DIR + "/fan-out";
        cleanDir(dir);
        final String configYaml = SOURCE_YAML + """
                transforms:
                  - name: partition
                    module: partition
                    inputs: [input]
                    parameters:
                      exclusive: true
                      partitions:
                        - name: a
                          filter: [{key: id, op: in, value: [a]}]
                        - name: b
                          filter: [{key: id, op: in, value: [b]}]
                sinks:
                  - name: store
                    module: storage
                    inputs: [partition.*]
                    parameters:
                      output: %s/${input.tag}/data
                      format: json
                      suffix: .json
                      numShards: 1
                """.formatted(dir) + marker(dir);

        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(configYaml));
        Assertions.assertTrue(outputs.containsKey("marker"), "outputs: " + outputs.keySet());
        pipeline.run().waitUntilFinish();
        Assertions.assertEquals("done", Files.readString(Path.of(dir, "_SUCCESS"), StandardCharsets.UTF_8));
        Assertions.assertTrue(Files.exists(Path.of(dir, "a", "data.json")));
        Assertions.assertTrue(Files.exists(Path.of(dir, "b", "data.json")));
    }

}
