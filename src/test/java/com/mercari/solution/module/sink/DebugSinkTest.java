package com.mercari.solution.module.sink;

import com.google.gson.JsonObject;
import com.mercari.solution.MPipeline;
import com.mercari.solution.config.Config;
import com.mercari.solution.util.pipeline.Debug;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.TestPipeline;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

public class DebugSinkTest {

    // Beam FileSystems treats a Windows absolute path ("C:/...") as a URI scheme,
    // so a relative path (resolved against the working directory) is used as workDir.
    private static final String WORK_DIR = "target/debug-sink-test";

    private static final String CONFIG_JSON = """
            {
              "sources": [
                {
                  "name": "create",
                  "module": "create",
                  "parameters": {
                    "type": "int64",
                    "elements": [0, 1, 2],
                    "select": [
                      { "name": "sequence" },
                      { "name": "message", "type": "string", "value": "hello" }
                    ]
                  }
                }
              ],
              "sinks": [
                {
                  "name": "debug",
                  "module": "debug",
                  "inputs": ["create"],
                  "parameters": {}
                }
              ]
            }
            """;

    @Test
    public void testDebugWithWorkDir() throws Exception {
        cleanDir(WORK_DIR);

        // On DirectRunner the debug sink writes inputs as Avro files under {workDir}/outputs/{name}
        final MPipeline.MPipelineServerOptions options = PipelineOptionsFactory
                .create()
                .as(MPipeline.MPipelineServerOptions.class);
        options.setWorkDir(WORK_DIR);

        final TestPipeline pipeline = TestPipeline
                .fromOptions(options)
                .enableAbandonedNodeEnforcement(false);

        final Config config = Config.load(CONFIG_JSON);
        MPipeline.apply(pipeline, config);
        pipeline.run();

        final Path outputDir = Path.of(WORK_DIR, "outputs", "debug");
        Assertions.assertTrue(Files.exists(outputDir), "debug output dir must exist: " + outputDir);
        Assertions.assertTrue(Files.exists(outputDir.resolve("schema.avro")), "schema.avro must exist");
        final List<Path> dataFiles = listFiles(outputDir).stream()
                .filter(p -> !p.getFileName().toString().equals("schema.avro"))
                .toList();
        Assertions.assertFalse(dataFiles.isEmpty(), "debug avro data files must exist under " + outputDir);
    }

    @Test
    public void testDebugWithoutWorkDir() throws Exception {
        // Without workDir the debug sink falls back to log output and the pipeline must terminate
        final TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);

        final Config config = Config.load(CONFIG_JSON);
        MPipeline.apply(pipeline, config);
        pipeline.run();
    }

    @Test
    public void testDebugOutputOfNestedTypes() throws Exception {
        // What the server returns for a run: the records of a map field and of an array of maps included.
        final String workDir = "target/debug-sink-nested-test";
        cleanDir(workDir);
        final MPipeline.MPipelineServerOptions options = PipelineOptionsFactory
                .create()
                .as(MPipeline.MPipelineServerOptions.class);
        options.setWorkDir(workDir);
        final TestPipeline pipeline = TestPipeline
                .fromOptions(options)
                .enableAbandonedNodeEnforcement(false);

        final Config config = Config.load("""
                sources:
                  - name: input
                    module: create
                    parameters:
                      type: element
                      elements:
                        - id: "a"
                          attrs: {"k1": 2.4, "k2": 3.5}
                          points:
                            - {"1-2": 2.4, "1-3": 12.0}
                            - {"1-2": 2.5}
                    schema:
                      fields:
                        - { name: id, type: string }
                        - { name: attrs, type: map, valueType: float64 }
                        - { name: points, type: map, valueType: float64, mode: repeated }
                sinks:
                  - name: debug
                    module: debug
                    inputs: [input]
                """);
        MPipeline.apply(pipeline, config);
        pipeline.run().waitUntilFinish();

        final JsonObject output = Debug.readDebugOutputs(Path.of(workDir)).get(0).getAsJsonObject();
        Assertions.assertEquals("debug", output.get("name").getAsString());
        Assertions.assertEquals(1, output.getAsJsonArray("records").size());
        final JsonObject data = output.getAsJsonArray("records").get(0).getAsJsonObject().getAsJsonObject("data");
        Assertions.assertEquals("a", data.get("id").getAsString());
        Assertions.assertEquals(2.4d, data.getAsJsonObject("attrs").get("k1").getAsDouble(), 1e-9);
        Assertions.assertEquals(3.5d, data.getAsJsonObject("attrs").get("k2").getAsDouble(), 1e-9);
        Assertions.assertEquals(2, data.getAsJsonArray("points").size());
        Assertions.assertEquals(12.0d, data.getAsJsonArray("points").get(0).getAsJsonObject().get("1-3").getAsDouble(), 1e-9);
        Assertions.assertEquals(2.5d, data.getAsJsonArray("points").get(1).getAsJsonObject().get("1-2").getAsDouble(), 1e-9);
    }

    private static void cleanDir(final String dir) throws IOException {
        final Path path = Path.of(dir);
        if (Files.exists(path)) {
            try (Stream<Path> walk = Files.walk(path)) {
                walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private static List<Path> listFiles(final Path dir) throws IOException {
        try (Stream<Path> walk = Files.walk(dir)) {
            return walk.filter(Files::isRegularFile).toList();
        }
    }

}
