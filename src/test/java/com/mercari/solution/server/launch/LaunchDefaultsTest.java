package com.mercari.solution.server.launch;

import com.mercari.solution.config.Config;
import com.mercari.solution.config.Options;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

public class LaunchDefaultsTest {

    @Test
    public void testPrecedenceExplicitBeforeEnv() {
        final LaunchDefaults defaults = LaunchDefaults.of(Map.of(
                "MERCARI_PIPELINE_LAUNCH_PROJECT", "env-project"));
        Assertions.assertEquals(Optional.of("ui-project"),
                defaults.resolve("direct", LaunchDefaults.KEY_PROJECT, "ui-project", "options-project"));
        Assertions.assertEquals(Optional.of("options-project"),
                defaults.resolve("direct", LaunchDefaults.KEY_PROJECT, " ", "options-project"));
        Assertions.assertEquals(Optional.of("env-project"),
                defaults.resolve("direct", LaunchDefaults.KEY_PROJECT, null, null));
    }

    @Test
    public void testRunnerSpecificBeforeCommon() {
        final LaunchDefaults defaults = LaunchDefaults.of(Map.of(
                "MERCARI_PIPELINE_LAUNCH_REGION", "us-central1",
                "MERCARI_PIPELINE_LAUNCH_DIRECT_REGION", "asia-northeast1"));
        Assertions.assertEquals("asia-northeast1", defaults.fromEnv("direct", LaunchDefaults.KEY_REGION));
        Assertions.assertEquals("us-central1", defaults.fromEnv("dataflow", LaunchDefaults.KEY_REGION));
        Assertions.assertEquals("us-central1", defaults.fromEnv("spark", LaunchDefaults.KEY_REGION));
    }

    @Test
    public void testLegacyAliases() {
        final LaunchDefaults defaults = LaunchDefaults.of(Map.of(
                "MERCARI_PIPELINE_DATAFLOW_PROJECT", "legacy-project",
                "MERCARI_PIPELINE_DATAFLOW_TEMPLATE_LOCATION", "gs://legacy/template.json",
                "MERCARI_PIPELINE_TEMP_LOCATION", "gs://legacy/temp"));
        // legacy project/region/temp names are common defaults (they were the only launch target before)
        Assertions.assertEquals("legacy-project", defaults.fromEnv("dataflow", LaunchDefaults.KEY_PROJECT));
        Assertions.assertEquals("legacy-project", defaults.fromEnv("direct", LaunchDefaults.KEY_PROJECT));
        // Dataflow-shaped values (worker SA, subnetwork, staging) never leak into other runners
        final LaunchDefaults dataflowOnly = LaunchDefaults.of(Map.of(
                "MERCARI_PIPELINE_DATAFLOW_SERVICE_ACCOUNT", "df-worker@p.iam.gserviceaccount.com",
                "MERCARI_PIPELINE_DATAFLOW_SUBNETWORK", "regions/r/subnetworks/df",
                "MERCARI_PIPELINE_DATAFLOW_STAGING_LOCATION", "gs://df/staging"));
        Assertions.assertEquals("df-worker@p.iam.gserviceaccount.com", dataflowOnly.fromEnv("dataflow", LaunchDefaults.KEY_SERVICE_ACCOUNT));
        Assertions.assertNull(dataflowOnly.fromEnv("direct", LaunchDefaults.KEY_SERVICE_ACCOUNT));
        Assertions.assertNull(dataflowOnly.fromEnv("direct", LaunchDefaults.KEY_SUBNETWORK));
        Assertions.assertNull(dataflowOnly.fromEnv("direct", LaunchDefaults.KEY_STAGING_LOCATION));
        Assertions.assertEquals("gs://df/staging", dataflowOnly.fromEnv("dataflow", LaunchDefaults.KEY_STAGING_LOCATION));
        Assertions.assertEquals("gs://legacy/template.json",
                defaults.fromEnv("dataflow", DataflowFlexTemplateLauncher.KEY_TEMPLATE_LOCATION));
        Assertions.assertEquals("gs://legacy/temp", defaults.fromEnv("dataflow", LaunchDefaults.KEY_TEMP_LOCATION));
        // the new name wins over the legacy one
        final LaunchDefaults both = LaunchDefaults.of(Map.of(
                "MERCARI_PIPELINE_DATAFLOW_PROJECT", "legacy-project",
                "MERCARI_PIPELINE_LAUNCH_PROJECT", "new-project"));
        Assertions.assertEquals("new-project", both.fromEnv("dataflow", LaunchDefaults.KEY_PROJECT));
    }

    @Test
    public void testRuntimeFallbacks() {
        final LaunchDefaults googleCloudProject = LaunchDefaults.of(Map.of("GOOGLE_CLOUD_PROJECT", "gcp-project"));
        Assertions.assertEquals("gcp-project", googleCloudProject.fromEnv("direct", LaunchDefaults.KEY_PROJECT));

        final int[] calls = new int[1];
        final LaunchDefaults metadata = new LaunchDefaults(new HashMap<>(),
                () -> { calls[0]++; return "meta-project"; },
                () -> "asia-northeast1",
                () -> "sa@meta.iam.gserviceaccount.com",
                () -> "sa@credentials.iam.gserviceaccount.com");
        Assertions.assertEquals("meta-project", metadata.fromEnv("direct", LaunchDefaults.KEY_PROJECT));
        Assertions.assertEquals("meta-project", metadata.fromEnv("dataflow", LaunchDefaults.KEY_PROJECT));
        Assertions.assertEquals(1, calls[0], "metadata lookups are cached");
        Assertions.assertEquals("asia-northeast1", metadata.fromEnv("direct", LaunchDefaults.KEY_REGION));
        Assertions.assertEquals("sa@meta.iam.gserviceaccount.com", metadata.fromEnv("direct", LaunchDefaults.KEY_SERVICE_ACCOUNT));
        // keys without a runtime fallback stay unresolved
        Assertions.assertNull(metadata.fromEnv("direct", CloudRunJobLauncher.KEY_JOB));

        final LaunchDefaults failing = new LaunchDefaults(new HashMap<>(),
                () -> { throw new IllegalStateException("no metadata"); }, () -> null, () -> null,
                () -> { throw new IllegalArgumentException("no credentials"); });
        Assertions.assertNull(failing.fromEnv("direct", LaunchDefaults.KEY_PROJECT));
        Assertions.assertNull(failing.fromEnv("spark", LaunchDefaults.KEY_SERVICE_ACCOUNT));
    }

    @Test
    public void testServiceAccountOfSparkBatches() {
        // Dataproc refuses the batch of a service account that names none, and runs that of a person as the person:
        // what counts is who sends the launch, not the account of the host
        final String[] sender = {"server@p.iam.gserviceaccount.com"};
        final Map<String, String> env = new HashMap<>();
        final LaunchDefaults defaults = new LaunchDefaults(env,
                () -> null, () -> null, () -> "host@p.iam.gserviceaccount.com", () -> sender[0]);
        Assertions.assertEquals("server@p.iam.gserviceaccount.com", defaults.fromEnv("spark", LaunchDefaults.KEY_SERVICE_ACCOUNT));
        Assertions.assertEquals("host@p.iam.gserviceaccount.com", defaults.fromEnv("direct", LaunchDefaults.KEY_SERVICE_ACCOUNT));

        // the credentials of a running server can change
        sender[0] = null;
        Assertions.assertNull(defaults.fromEnv("spark", LaunchDefaults.KEY_SERVICE_ACCOUNT));

        env.put("MERCARI_PIPELINE_LAUNCH_SERVICE_ACCOUNT", "common@p.iam.gserviceaccount.com");
        Assertions.assertEquals("common@p.iam.gserviceaccount.com", defaults.fromEnv("spark", LaunchDefaults.KEY_SERVICE_ACCOUNT));
        env.put("MERCARI_PIPELINE_LAUNCH_SPARK_SERVICE_ACCOUNT", "spark@p.iam.gserviceaccount.com");
        Assertions.assertEquals("spark@p.iam.gserviceaccount.com", defaults.fromEnv("spark", LaunchDefaults.KEY_SERVICE_ACCOUNT));
    }

    @Test
    public void testJobAndImageAreRunnerOnly() {
        // the job / image decide which runner runs: a common variable must not serve every runner
        final LaunchDefaults defaults = LaunchDefaults.of(Map.of(
                "MERCARI_PIPELINE_LAUNCH_JOB", "shared-job",
                "MERCARI_PIPELINE_LAUNCH_IMAGE", "shared-image",
                "MERCARI_PIPELINE_LAUNCH_DIRECT_JOB", "direct-job",
                "MERCARI_PIPELINE_LAUNCH_REGION", "asia-northeast1"));
        Assertions.assertEquals("direct-job", defaults.fromEnv("direct", LaunchDefaults.KEY_JOB));
        Assertions.assertNull(defaults.fromEnv("prism", LaunchDefaults.KEY_JOB));
        Assertions.assertNull(defaults.fromEnv("direct", LaunchDefaults.KEY_IMAGE));
        Assertions.assertNull(defaults.fromEnv("prism", LaunchDefaults.KEY_IMAGE));
        Assertions.assertEquals("asia-northeast1", defaults.fromEnv("prism", LaunchDefaults.KEY_REGION), "other keys still fall back");
        final IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> defaults.require("prism", LaunchDefaults.KEY_JOB));
        Assertions.assertTrue(e.getMessage().contains("MERCARI_PIPELINE_LAUNCH_PRISM_JOB"), e.getMessage());
        Assertions.assertFalse(e.getMessage().contains("MERCARI_PIPELINE_LAUNCH_JOB "), "the common name is not an option: " + e.getMessage());
        Assertions.assertFalse(e.getMessage().contains("(or "), e.getMessage());
    }

    @Test
    public void testCommonSubnetworkIsNotReadForSpark() {
        // set for Dataflow or worker pools: Spark batches stay in the default subnetwork unless theirs is named
        final LaunchDefaults common = LaunchDefaults.of(Map.of(
                "MERCARI_PIPELINE_LAUNCH_SUBNETWORK", "regions/r/subnetworks/shared"));
        Assertions.assertNull(common.fromEnv("spark", LaunchDefaults.KEY_SUBNETWORK));
        Assertions.assertEquals("regions/r/subnetworks/shared", common.fromEnv("dataflow", LaunchDefaults.KEY_SUBNETWORK));
        Assertions.assertEquals("regions/r/subnetworks/shared", common.fromEnv("direct", LaunchDefaults.KEY_SUBNETWORK));

        final LaunchDefaults spark = LaunchDefaults.of(Map.of(
                "MERCARI_PIPELINE_LAUNCH_SUBNETWORK", "regions/r/subnetworks/shared",
                "MERCARI_PIPELINE_LAUNCH_SPARK_SUBNETWORK", "spark-subnetwork"));
        Assertions.assertEquals(Optional.of("spark-subnetwork"), spark.resolve("spark", LaunchDefaults.KEY_SUBNETWORK, " "));
        Assertions.assertEquals(Optional.of("typed"), spark.resolve("spark", LaunchDefaults.KEY_SUBNETWORK, "typed"));
    }

    @Test
    public void testRequireMessageNamesEnvVars() {
        final LaunchDefaults defaults = LaunchDefaults.of(Map.of());
        final IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> defaults.require("direct", LaunchDefaults.KEY_REGION));
        Assertions.assertTrue(e.getMessage().contains("MERCARI_PIPELINE_LAUNCH_DIRECT_REGION"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("MERCARI_PIPELINE_LAUNCH_REGION"), e.getMessage());
    }

    @Test
    public void testOptionsProjectAndRegion() throws Exception {
        final Config config = Config.load("""
                options:
                  gcp:
                    project: gcp-project
                    workerRegion: asia-northeast1
                  dataflow:
                    project: df-project
                    region: us-central1
                sources:
                  - name: in
                    module: create
                    parameters:
                      elements: [1]
                """, null, Config.Format.yaml, (String) null);
        final Options options = config.getOptions();
        Assertions.assertEquals("df-project", LaunchDefaults.optionsProject("dataflow", options));
        Assertions.assertEquals("us-central1", LaunchDefaults.optionsRegion("dataflow", options));
        // other runners use the common gcp options
        Assertions.assertEquals("gcp-project", LaunchDefaults.optionsProject("direct", options));
        Assertions.assertEquals("asia-northeast1", LaunchDefaults.optionsRegion("direct", options));
        Assertions.assertEquals("gcp-project", LaunchDefaults.optionsProject("spark", options));
        Assertions.assertNull(LaunchDefaults.optionsProject("direct", null));

        // a Dataflow-only config still resolves for other runners (last resort), and vice versa
        final Config dataflowOnly = Config.load("""
                options:
                  dataflow:
                    project: df-project
                    region: us-central1
                sources:
                  - name: in
                    module: create
                    parameters:
                      elements: [1]
                """, null, Config.Format.yaml, (String) null);
        Assertions.assertEquals("df-project", LaunchDefaults.optionsProject("spark", dataflowOnly.getOptions()));
        Assertions.assertEquals("us-central1", LaunchDefaults.optionsRegion("direct", dataflowOnly.getOptions()));
        final Config gcpOnly = Config.load("""
                options:
                  gcp:
                    project: gcp-project
                sources:
                  - name: in
                    module: create
                    parameters:
                      elements: [1]
                """, null, Config.Format.yaml, (String) null);
        Assertions.assertEquals("gcp-project", LaunchDefaults.optionsProject("dataflow", gcpOnly.getOptions()));
        Assertions.assertNull(LaunchDefaults.optionsRegion("dataflow", gcpOnly.getOptions()));
    }

    @Test
    public void testLabels() {
        final LaunchDefaults defaults = LaunchDefaults.of(Map.of(
                "MERCARI_PIPELINE_LAUNCH_LABELS", "team=data, env=prod"));
        final Map<String, String> labels = defaults.labels("direct");
        Assertions.assertEquals("data", labels.get("team"));
        Assertions.assertEquals("prod", labels.get("env"));
        Assertions.assertTrue(LaunchDefaults.of(Map.of()).labels("direct").isEmpty());
    }

}
