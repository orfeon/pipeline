package com.mercari.solution.config;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

/**
 * {@code ${env.<NAME>}} in args values: processes that share a config and args (the tasks of a job) resolve it
 * against their own environment, and the config handed to them keeps what only they can resolve.
 */
public class ConfigArgsEnvTest {

    private static final String CONFIG = """
            system:
              args:
                runDate: "2026-12-04"
                taskIndex: "${env.BATCH_TASK_INDEX!'0'}"
                taskCount: "${env.BATCH_TASK_COUNT!'1'}"
                shard: "${args.runDate}/part-${args.taskIndex}-of-${args.taskCount}"
                region: "${['tokyo','osaka','nagoya'][(env.BATCH_TASK_INDEX!'0')?number]}"
            sources:
              - name: input
                module: create
                parameters:
                  type: element
                  schema:
                    fields:
                      - {name: id, type: string}
                      - {name: region, type: string}
                  elements:
                    - {id: "${args.shard}", region: "${args.region}"}
            sinks:
              - name: out
                module: debug
                inputs: [input]
            """;

    private static Config parse(final String config, final Map<String, String> args, final Map<String, String> env) {
        return Config.parse(config, null, Config.Format.yaml, args, env);
    }

    private static JsonObject element(final Config config) {
        return config.getSources().getFirst().getParameters().getAsJsonArray("elements").get(0).getAsJsonObject();
    }

    @Test
    public void testTasksResolveTheSameConfigDifferently() {
        for(int index = 0; index < 3; index++) {
            final Config config = parse(CONFIG, Map.of(), Map.of("BATCH_TASK_INDEX", String.valueOf(index), "BATCH_TASK_COUNT", "3"));
            Assertions.assertEquals("2026-12-04/part-" + index + "-of-3", element(config).get("id").getAsString());
            Assertions.assertEquals(List.of("tokyo", "osaka", "nagoya").get(index), element(config).get("region").getAsString());
            // the modules' runtime template args and the content state what this task ran with
            final Map<String, String> args = config.getSources().getFirst().getArgs();
            Assertions.assertEquals(String.valueOf(index), args.get("taskIndex"), args::toString);
            final JsonObject declared = JsonParser.parseString(config.getContent()).getAsJsonObject()
                    .getAsJsonObject("system").getAsJsonObject("args");
            Assertions.assertEquals(String.valueOf(index), declared.get("taskIndex").getAsString(), config.getContent());
            Assertions.assertTrue(Config.unresolvedArgs(config.getContent()).isEmpty(), config.getContent());
        }
    }

    @Test
    public void testDefaultWhereTheVariableIsNotSet() {
        final Config config = parse(CONFIG, Map.of(), Map.of());
        Assertions.assertEquals("2026-12-04/part-0-of-1", element(config).get("id").getAsString());
        Assertions.assertEquals("tokyo", element(config).get("region").getAsString());
    }

    @Test
    public void testNoDefaultFailsWhereTheVariableIsNotSet() {
        final String config = CONFIG.replace("${env.BATCH_TASK_INDEX!'0'}", "${env.BATCH_TASK_INDEX}");
        Assertions.assertEquals("2026-12-04/part-2-of-1",
                element(parse(config, Map.of(), Map.of("BATCH_TASK_INDEX", "2"))).get("id").getAsString());
        final Throwable e = Assertions.assertThrows(Throwable.class, () -> parse(config, Map.of(), Map.of()));
        final String message = messages(e);
        Assertions.assertTrue(message.contains("args.taskIndex reads environment variable BATCH_TASK_INDEX"), message);
        Assertions.assertTrue(message.contains("${env.BATCH_TASK_INDEX!'0'}"), message);

        // however the variable is written
        for(final String read : List.of("${env.BIGQUERY_PROC_PARAM.target_date}", "${env['BIGQUERY_PROC_PARAM.target_date']}",
                "${(env.BIGQUERY_PROC_PARAM.target_date)?upper_case}")) {
            final String procedure = CONFIG.replace("${env.BATCH_TASK_INDEX!'0'}", read);
            final String procedureMessage = messages(Assertions.assertThrows(Throwable.class, () -> parse(procedure, Map.of(), Map.of())));
            Assertions.assertTrue(procedureMessage.contains(
                    "args.taskIndex reads environment variable BIGQUERY_PROC_PARAM.target_date, which is not set"), procedureMessage);
        }
    }

    @Test
    public void testAnotherFailureIsNotBlamedOnAnUnsetVariable() {
        // the unset variable has its default: what fails is the arg nobody declared
        final String config = CONFIG.replace("${env.BATCH_TASK_INDEX!'0'}", "${env.BATCH_TASK_INDEX!'0'}-${args.undeclared}");
        final String message = messages(Assertions.assertThrows(Throwable.class, () -> parse(config, Map.of(), Map.of())));
        Assertions.assertFalse(message.contains("which is not set in this process"), message);
        Assertions.assertFalse(message.contains("reads environment variable"), message);

        // and of two unset variables, only the one without a default is named
        final String two = CONFIG.replace("${env.BATCH_TASK_INDEX!'0'}", "${env.BATCH_TASK_INDEX!'0'}-${env.MPIPELINE_ENV_STAGE}");
        final String twoMessage = messages(Assertions.assertThrows(Throwable.class, () -> parse(two, Map.of(), Map.of())));
        Assertions.assertTrue(twoMessage.contains("args.taskIndex reads environment variable MPIPELINE_ENV_STAGE, which is not set"), twoMessage);
        Assertions.assertTrue(twoMessage.contains("${env.MPIPELINE_ENV_STAGE!'0'}"), twoMessage);
    }

    @Test
    public void testOnlyAllowedVariablesAreReadable() {
        final String config = """
                system:
                  args:
                    stage: "${env.MPIPELINE_ENV_STAGE!'dev'}"
                    token: "${env.SECRET_TOKEN!'none'}"
                sources:
                  - name: input
                    module: create
                    parameters:
                      elements: ["${args.stage}", "${args.token}"]
                """;
        // refused even though the template has a default, and whether or not the variable is set
        for(final Map<String, String> env : List.of(Map.of("SECRET_TOKEN", "s3cret"), Map.<String, String>of())) {
            final Throwable e = Assertions.assertThrows(Throwable.class, () -> parse(config, Map.of(), env));
            final String message = messages(e);
            Assertions.assertTrue(message.contains("environment variable SECRET_TOKEN is not readable from a config"), message);
            Assertions.assertFalse(message.contains("s3cret"), message);
        }

        // names under the operator's prefix are readable
        final Config config2 = parse(config.replace("${env.SECRET_TOKEN!'none'}", "x"), Map.of(),
                Map.of("MPIPELINE_ENV_STAGE", "prod", "SECRET_TOKEN", "s3cret"));
        Assertions.assertEquals("prod", config2.getSources().getFirst().getArgs().get("stage"));
        Assertions.assertFalse(config2.getContent().contains("s3cret"));

        Assertions.assertTrue(ArgsEnv.isReadable("CLOUD_RUN_TASK_INDEX"));
        // the attempt of a retried task, on each platform that tells it
        Assertions.assertTrue(ArgsEnv.isReadable("BATCH_TASK_RETRY_ATTEMPT"));
        Assertions.assertTrue(ArgsEnv.isReadable("CLOUD_RUN_TASK_ATTEMPT"));
        Assertions.assertTrue(ArgsEnv.isReadable("AWS_BATCH_JOB_ATTEMPT"));
        Assertions.assertTrue(ArgsEnv.isReadable("MPIPELINE_ENV_STAGE"));
        Assertions.assertFalse(ArgsEnv.isReadable("MPIPELINE_ENV_"));
        Assertions.assertFalse(ArgsEnv.isReadable("MPIPELINE_CONFIG"));
        Assertions.assertFalse(ArgsEnv.isReadable("PATH"));
        Assertions.assertFalse(ArgsEnv.isReadable(null));
        // what the process hands to templates holds nothing else
        Assertions.assertTrue(ArgsEnv.process().keySet().stream().allMatch(ArgsEnv::isReadable));
        // the readable variables cannot be listed from a template
        final String keys = config.replace("${env.SECRET_TOKEN!'none'}", "${env?keys?join(',')}");
        Assertions.assertThrows(Throwable.class, () -> parse(keys, Map.of(), Map.of("MPIPELINE_ENV_STAGE", "prod")));
    }

    @Test
    public void testLaunchContentLeavesEnvArgsToTheProcessThatRuns() {
        // the launching process (a server) has no task index: it validates against the defaults ...
        final Config launched = parse(CONFIG, Map.of("runDate", "2027-01-01"), Map.of());
        Assertions.assertEquals("2027-01-01/part-0-of-1", element(launched).get("id").getAsString());
        Assertions.assertEquals(List.of("taskIndex", "taskCount", "shard", "region"), List.copyOf(launched.getEnvArgs().keySet()));
        Assertions.assertEquals("${env.BATCH_TASK_INDEX!'0'}", launched.getEnvArgs().get("taskIndex"));
        Assertions.assertEquals("${args.runDate}/part-${args.taskIndex}-of-${args.taskCount}", launched.getEnvArgs().get("shard"));

        // ... and hands over a config in which only what it can settle is settled
        final JsonObject content = JsonParser.parseString(launched.getLaunchContent()).getAsJsonObject();
        final JsonObject args = content.getAsJsonObject("system").getAsJsonObject("args");
        Assertions.assertEquals("2027-01-01", args.get("runDate").getAsString());
        Assertions.assertEquals("${env.BATCH_TASK_INDEX!'0'}", args.get("taskIndex").getAsString());
        Assertions.assertEquals("${env.BATCH_TASK_COUNT!'1'}", args.get("taskCount").getAsString());
        // a settled arg is written into the declarations that refer to it
        Assertions.assertEquals("2027-01-01/part-${args.taskIndex}-of-${args.taskCount}", args.get("shard").getAsString());
        final JsonObject element = content.getAsJsonArray("sources").get(0).getAsJsonObject()
                .getAsJsonObject("parameters").getAsJsonArray("elements").get(0).getAsJsonObject();
        Assertions.assertEquals("${args.shard}", element.get("id").getAsString());
        Assertions.assertEquals("${args.region}", element.get("region").getAsString());

        // each task loads that config, without the launch args, and resolves the rest from its own environment
        for(int index = 0; index < 3; index++) {
            final Config task = parse(launched.getLaunchContent(), Map.of(),
                    Map.of("BATCH_TASK_INDEX", String.valueOf(index), "BATCH_TASK_COUNT", "3"));
            Assertions.assertEquals("2027-01-01/part-" + index + "-of-3", element(task).get("id").getAsString());
            Assertions.assertEquals(List.of("tokyo", "osaka", "nagoya").get(index), element(task).get("region").getAsString());
        }
    }

    @Test
    public void testConfigWithoutEnvArgsLaunchesItsContent() {
        final String config = CONFIG
                .replace("${env.BATCH_TASK_INDEX!'0'}", "0")
                .replace("${env.BATCH_TASK_COUNT!'1'}", "1")
                .replace("${['tokyo','osaka','nagoya'][(env.BATCH_TASK_INDEX!'0')?number]}", "tokyo");
        final Config loaded = parse(config, Map.of(), Map.of("BATCH_TASK_INDEX", "2"));
        Assertions.assertTrue(loaded.getEnvArgs().isEmpty());
        Assertions.assertEquals(loaded.getContent(), loaded.getLaunchContent());
        Assertions.assertEquals("2026-12-04/part-0-of-1", element(loaded).get("id").getAsString());
    }

    @Test
    public void testLoadTimeArgOverridesTheEnvironment() {
        // --args.taskIndex=7 replaces the declaration: one shard can be reproduced anywhere
        final Config config = parse(CONFIG, Map.of("taskIndex", "7", "region", "kyoto"),
                Map.of("BATCH_TASK_INDEX", "1", "BATCH_TASK_COUNT", "3"));
        Assertions.assertEquals("2026-12-04/part-7-of-3", element(config).get("id").getAsString());
        Assertions.assertEquals("kyoto", element(config).get("region").getAsString());
        // shard still depends on taskCount, which the environment gives
        Assertions.assertEquals(List.of("taskCount", "shard"), List.copyOf(config.getEnvArgs().keySet()));
        final JsonObject args = JsonParser.parseString(config.getLaunchContent()).getAsJsonObject()
                .getAsJsonObject("system").getAsJsonObject("args");
        Assertions.assertEquals("7", args.get("taskIndex").getAsString());
        Assertions.assertEquals("2026-12-04/part-7-of-${args.taskCount}", args.get("shard").getAsString());
    }

    @Test
    public void testEnvArgSelectsTheContext() {
        // system.context is config text like any other: an env-derived arg switches which modules run
        final String config = """
                system:
                  context: "${args.mode}"
                  args:
                    mode: "${((env.CLOUD_RUN_TASK_INDEX!'0') == '0')?then('first', 'rest')}"
                sources:
                  - name: input
                    module: create
                    tags: [first]
                    parameters:
                      elements: [1]
                  - name: input
                    module: create
                    tags: [rest]
                    parameters:
                      elements: [2]
                """;
        final Config first = parse(config, Map.of(), Map.of("CLOUD_RUN_TASK_INDEX", "0"));
        Assertions.assertEquals("first", first.getSystem().getContext());
        Assertions.assertFalse(first.getSources().get(0).getIgnore());
        Assertions.assertTrue(first.getSources().get(1).getIgnore());
        final Config rest = parse(config, Map.of(), Map.of("CLOUD_RUN_TASK_INDEX", "4"));
        Assertions.assertEquals("rest", rest.getSystem().getContext());
        Assertions.assertTrue(rest.getSources().get(0).getIgnore());
        Assertions.assertFalse(rest.getSources().get(1).getIgnore());
        // the context stays open in the config handed to the tasks
        Assertions.assertEquals("${args.mode}", JsonParser.parseString(first.getLaunchContent()).getAsJsonObject()
                .getAsJsonObject("system").get("context").getAsString());
    }

    private static final String PROCEDURE_CONFIG = """
            system:
              args:
                date: "${env.BIGQUERY_PROC_PARAM.target_date!'2026-01-01'}"
                limit: "${env['BIGQUERY_PROC_PARAM.max_rows']!'10'}"
                next: "${(env.BIGQUERY_PROC_PARAM.max_rows!'10')?number + 1}"
            sources:
              - name: input
                module: create
                parameters:
                  elements: ["${args.date}", "${args.limit}", "${args.next}"]
            """;

    private static List<String> elements(final Config config) {
        return config.getSources().getFirst().getParameters().getAsJsonArray("elements").asList().stream()
                .map(com.google.gson.JsonElement::getAsString)
                .toList();
    }

    @Test
    public void testBigQueryProcedureParameters() {
        // BigQuery hands the parameters of a Spark stored procedure over JSON encoded: a string comes quoted
        final Config called = parse(PROCEDURE_CONFIG, Map.of(), Map.of(
                "BIGQUERY_PROC_PARAM.target_date", "\"2026-12-04\"",
                "BIGQUERY_PROC_PARAM.max_rows", "500"));
        Assertions.assertEquals(List.of("2026-12-04", "500", "501"), elements(called));

        // not set (a local run, a validation) or NULL: the default
        Assertions.assertEquals(List.of("2026-01-01", "10", "11"), elements(parse(PROCEDURE_CONFIG, Map.of(), Map.of())));
        Assertions.assertEquals(List.of("2026-01-01", "500", "501"), elements(parse(PROCEDURE_CONFIG, Map.of(), Map.of(
                "BIGQUERY_PROC_PARAM.target_date", "null",
                "BIGQUERY_PROC_PARAM.max_rows", "500"))));

        // they are env-derived like the task variables: left to the process that runs the config
        Assertions.assertEquals(List.of("date", "limit", "next"), List.copyOf(called.getEnvArgs().keySet()));
        Assertions.assertTrue(called.getLaunchContent().contains("${env.BIGQUERY_PROC_PARAM.target_date!'2026-01-01'}"),
                called.getLaunchContent());

        Assertions.assertTrue(ArgsEnv.isReadable("BIGQUERY_PROC_PARAM.target_date"));
        Assertions.assertFalse(ArgsEnv.isReadable("BIGQUERY_PROC_PARAM."));
        Assertions.assertFalse(ArgsEnv.isReadable("BIGQUERY_PROC_PARAM"));
        Assertions.assertFalse(ArgsEnv.isReadable("BIGQUERY_EMULATOR_HOST"));

        Assertions.assertEquals("a b", ArgsEnv.decodeProcParam("\"a b\""));
        Assertions.assertEquals("a\"b", ArgsEnv.decodeProcParam("\"a\\\"b\""));
        Assertions.assertEquals("12.5", ArgsEnv.decodeProcParam("12.5"));
        Assertions.assertEquals("true", ArgsEnv.decodeProcParam("true"));
        Assertions.assertEquals("[1,2]", ArgsEnv.decodeProcParam("[1,2]"));
        Assertions.assertEquals("2026-12-04", ArgsEnv.decodeProcParam("2026-12-04")); // not JSON: as written
        Assertions.assertNull(ArgsEnv.decodeProcParam("null"));
    }

    @Test
    public void testBigQueryProcedureParametersMustBePlain() {
        // whoever calls the procedure sets them, and the procedure runs as its connection's service account:
        // a value that could become template text once pasted into the config or a later arg is refused
        for(final String value : List.of(
                "\"${utils.gcp.accessToken()}\"",
                "\"x') + utils.gcp.accessToken() + ('\"",
                "\"a\\\"b\"",
                "{\"a\": 1}",
                "[\"a\",\"b\"]",
                "\"<#assign x = 1>\"")) {
            final Throwable e = Assertions.assertThrows(Throwable.class, () -> parse(PROCEDURE_CONFIG, Map.of(),
                    Map.of("BIGQUERY_PROC_PARAM.target_date", value)), value);
            final String message = messages(e);
            Assertions.assertTrue(message.contains("BIGQUERY_PROC_PARAM.target_date must be a plain value"), message);
            Assertions.assertFalse(message.contains("accessToken"), message);
        }
        // an array of numbers holds none of the refused characters: it arrives as its JSON text
        Assertions.assertEquals("[1,2]", elements(parse(PROCEDURE_CONFIG, Map.of(),
                Map.of("BIGQUERY_PROC_PARAM.target_date", "[1,2]"))).getFirst());
        // the operator's own variables are not held to it: they are trusted like the container arguments
        final String config = PROCEDURE_CONFIG.replace("${env.BIGQUERY_PROC_PARAM.target_date!'2026-01-01'}", "${env.MPIPELINE_ENV_NOTE!''}");
        Assertions.assertEquals("it's \"quoted\"", elements(parse(config, Map.of(), Map.of("MPIPELINE_ENV_NOTE", "it's \"quoted\""))).getFirst());
    }

    @Test
    public void testWarnsWhenTasksWouldDoTheSameWork() throws Exception {
        final String plain = """
                sources:
                  - name: input
                    module: create
                    parameters:
                      elements: [1]
                """;
        final Config same = parse(plain, Map.of(), Map.of());
        Assertions.assertFalse(same.readsEnvironment());
        // one of several tasks, and nothing in the config tells them apart
        final String warning = ArgsEnv.sameWorkWarning(Map.of("BATCH_TASK_COUNT", "8", "BATCH_TASK_INDEX", "3"), same);
        Assertions.assertNotNull(warning);
        Assertions.assertTrue(warning.contains("one of 8 tasks (BATCH_TASK_COUNT=8)"), warning);
        Assertions.assertTrue(warning.contains("${env.BATCH_TASK_INDEX!'0'}"), warning);
        Assertions.assertTrue(ArgsEnv.sameWorkWarning(Map.of("CLOUD_RUN_TASK_COUNT", "2"), same).contains("${env.CLOUD_RUN_TASK_INDEX!'0'}"));
        Assertions.assertTrue(ArgsEnv.sameWorkWarning(Map.of("AWS_BATCH_JOB_ARRAY_SIZE", "2"), same).contains("${env.AWS_BATCH_JOB_ARRAY_INDEX!'0'}"));

        // a single task, no task count, or a count that is not a number: nothing to say
        Assertions.assertNull(ArgsEnv.sameWorkWarning(Map.of("BATCH_TASK_COUNT", "1"), same));
        Assertions.assertNull(ArgsEnv.sameWorkWarning(Map.of(), same));
        Assertions.assertNull(ArgsEnv.sameWorkWarning(Map.of("BATCH_TASK_COUNT", "many"), same));
        Assertions.assertNull(ArgsEnv.sameWorkWarning(Map.of("BATCH_TASK_COUNT", "8"), Config.empty()));

        // a config that reads the environment tells its tasks apart, also when the variable is one of its own
        final Map<String, String> task = Map.of("BATCH_TASK_COUNT", "3", "BATCH_TASK_INDEX", "1");
        Assertions.assertNull(ArgsEnv.sameWorkWarning(task, parse(CONFIG, Map.of(), task)));
        final String own = plain.replace("sources:", "system:\n  args:\n    region: \"${env.MPIPELINE_ENV_REGION!'tokyo'}\"\nsources:");
        Assertions.assertNull(ArgsEnv.sameWorkWarning(task, parse(own, Map.of(), task)));

        // ... or when an imported config does
        final java.nio.file.Path dir = java.nio.file.Path.of("target/config-args-env-test");
        java.nio.file.Files.createDirectories(dir);
        java.nio.file.Files.writeString(dir.resolve("imported.yaml"), own);
        final String importing = """
                system:
                  imports:
                    - base: "%s/"
                      files: ["imported.yaml"]
                """.formatted(dir.toString().replace('\\', '/'));
        final Config imports = parse(importing, Map.of(), task);
        Assertions.assertTrue(imports.getEnvArgs().isEmpty());
        Assertions.assertTrue(imports.readsEnvironment());
        Assertions.assertNull(ArgsEnv.sameWorkWarning(task, imports));
    }

    private static String messages(final Throwable e) {
        final StringBuilder sb = new StringBuilder();
        for(Throwable t = e; t != null; t = t.getCause()) {
            sb.append(t.getMessage()).append('\n');
        }
        return sb.toString();
    }

}
