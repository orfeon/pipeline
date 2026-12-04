package com.mercari.solution;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/**
 * The entry point of a BigQuery stored procedure for Apache Spark: no arguments, the config fixed where the
 * procedure is created ({@code MPIPELINE_CONFIG}, or a config file in a jar of {@code jar_uris}).
 */
public class MPipelineProcedureTest {

    private static final String DIR = "target/mpipeline-procedure-test/";

    private static final String CONFIG = """
            system:
              args:
                date: "${env.BIGQUERY_PROC_PARAM.target_date!'2026-01-01'}"
            sources:
              - name: input
                module: create
                parameters:
                  type: element
                  schema:
                    fields:
                      - {name: id, type: string}
                  elements:
                    - {id: "run-${args.date}"}
            sinks:
              - name: out
                module: storage
                inputs: [input]
                parameters:
                  output: %s
                  format: json
            """;

    /** A classpath of its own (no parent), holding the given files: what the jars of jar_uris add. */
    private static ClassLoader classpath(final String name, final Map<String, String> files) throws Exception {
        final Path dir = Path.of(DIR, name);
        Files.createDirectories(dir);
        for(final Map.Entry<String, String> file : files.entrySet()) {
            Files.writeString(dir.resolve(file.getKey()), file.getValue(), StandardCharsets.UTF_8);
        }
        return new URLClassLoader(new URL[]{dir.toUri().toURL()}, null);
    }

    @Test
    public void testConfigFromTheEnvironment() throws Exception {
        final String[] args = MPipelineProcedure.pipelineArgs(new String[0],
                Map.of("MPIPELINE_CONFIG", " gs://bucket/configs/daily.yaml "), classpath("env", Map.of()));
        Assertions.assertEquals(List.of("--runner=SparkRunner", "--config=gs://bucket/configs/daily.yaml"), List.of(args));

        // the environment wins over a config on the classpath
        final String[] both = MPipelineProcedure.pipelineArgs(null,
                Map.of("MPIPELINE_CONFIG", "data:e30="), classpath("env-both", Map.of("mpipeline-config.yaml", "sources: []")));
        Assertions.assertEquals(List.of("--runner=SparkRunner", "--config=data:e30="), List.of(both));
    }

    @Test
    public void testConfigFromTheClasspath() throws Exception {
        final String config = CONFIG.formatted("unused");
        for(final String name : MPipelineProcedure.CONFIG_RESOURCES) {
            final String[] args = MPipelineProcedure.pipelineArgs(new String[0],
                    Map.of("MPIPELINE_CONFIG", " "), classpath("classpath-" + name, Map.of(name, config)));
            Assertions.assertEquals(List.of("--runner=SparkRunner", "--config=" + config), List.of(args), name);
        }

        // the same jar listed through a parent and a child class loader is one config, not two
        final Path dir = Path.of(DIR, "classpath-twice");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("mpipeline-config.yaml"), config, StandardCharsets.UTF_8);
        final URL[] urls = {dir.toUri().toURL()};
        final String[] args = MPipelineProcedure.pipelineArgs(new String[0], Map.of(),
                new URLClassLoader(urls, new URLClassLoader(urls, null)));
        Assertions.assertEquals(List.of("--runner=SparkRunner", "--config=" + config), List.of(args));
    }

    @Test
    public void testConfigMustBeFixedOnce() throws Exception {
        final IllegalStateException none = Assertions.assertThrows(IllegalStateException.class,
                () -> MPipelineProcedure.pipelineArgs(new String[0], Map.of(), classpath("none", Map.of("other.yaml", "x"))));
        Assertions.assertTrue(none.getMessage().contains("spark.dataproc.driverEnv.MPIPELINE_CONFIG"), none.getMessage());
        Assertions.assertTrue(none.getMessage().contains("mpipeline-config.yaml"), none.getMessage());

        final IllegalStateException two = Assertions.assertThrows(IllegalStateException.class,
                () -> MPipelineProcedure.pipelineArgs(new String[0], Map.of(),
                        classpath("two", Map.of("mpipeline-config.yaml", "a: 1", "mpipeline-config.json", "{}"))));
        Assertions.assertTrue(two.getMessage().contains("more than one config on the classpath"), two.getMessage());
    }

    @Test
    public void testArgumentsCannotChooseTheConfig() throws Exception {
        final ClassLoader classpath = classpath("args", Map.of("mpipeline-config.yaml", "sources: []"));
        for(final String arg : List.of("--config=gs://other/config.yaml", "--config")) {
            final IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> MPipelineProcedure.pipelineArgs(new String[]{arg}, Map.of(), classpath), arg);
            Assertions.assertTrue(e.getMessage().contains("--config is not accepted here"), e.getMessage());
        }
        // other pipeline options pass through, and a runner given by hand replaces the default
        final String[] args = MPipelineProcedure.pipelineArgs(new String[]{"--runner=DirectRunner", "--args.x=1"}, Map.of(), classpath);
        Assertions.assertEquals(List.of("--config=sources: []", "--runner=DirectRunner", "--args.x=1"), List.of(args));
    }

    @Test
    public void testRunsTheFixedConfig() throws Exception {
        final Path output = Path.of(DIR, "run");
        if(Files.exists(output)) {
            try(var files = Files.list(output)) {
                for(final Path p : files.toList()) Files.deleteIfExists(p);
            }
        }
        final String config = CONFIG.formatted(DIR + "run/out");
        final String[] args = MPipelineProcedure.pipelineArgs(new String[]{"--runner=DirectRunner"},
                Map.of("MPIPELINE_CONFIG", "data:" + Base64.getEncoder().encodeToString(config.getBytes(StandardCharsets.UTF_8))),
                classpath("run-classpath", Map.of()));

        MPipeline.main(args);

        // no procedure parameter in this process: the config's default
        final StringBuilder written = new StringBuilder();
        try(var files = Files.list(output)) {
            for(final Path p : files.toList()) {
                if(Files.isRegularFile(p)) written.append(Files.readString(p, StandardCharsets.UTF_8));
            }
        }
        Assertions.assertTrue(written.toString().contains("run-2026-01-01"), written.toString());
    }

}
