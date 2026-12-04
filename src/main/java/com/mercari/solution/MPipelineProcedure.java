package com.mercari.solution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Entry point ({@code main_class}) for a BigQuery stored procedure for Apache Spark.
 * <p>
 * A procedure starts its main class without arguments, so the two things {@link MPipeline} takes from them come
 * from elsewhere: the runner is {@code SparkRunner}, and the config is the one fixed where the procedure is
 * created — by whoever runs {@code CREATE PROCEDURE}, never by whoever calls it:
 * <ol>
 *   <li>the {@code MPIPELINE_CONFIG} environment variable, set through the procedure's {@code properties}
 *   ({@code spark.dataproc.driverEnv.MPIPELINE_CONFIG}): any form {@code --config} accepts — a {@code gs://}
 *   path, a Parameter Manager version, or the config itself as {@code data:<base64>};</li>
 *   <li>otherwise a config file on the classpath ({@link #CONFIG_RESOURCES}), packed in a jar that the
 *   procedure lists in {@code jar_uris}.</li>
 * </ol>
 * What a caller passes to {@code CALL} reaches the pipeline only where the config asks for it, as
 * {@code ${env.BIGQUERY_PROC_PARAM.<parameter>}} in an args value (see {@link com.mercari.solution.config.ArgsEnv}).
 */
public class MPipelineProcedure {

    private static final Logger LOG = LoggerFactory.getLogger(MPipelineProcedure.class);

    static final String ENV_CONFIG = "MPIPELINE_CONFIG";

    /** The classpath names a config is looked up under when {@code MPIPELINE_CONFIG} is not set. */
    static final List<String> CONFIG_RESOURCES = List.of(
            "mpipeline-config.yaml",
            "mpipeline-config.yml",
            "mpipeline-config.json");

    static final String DEFAULT_RUNNER = "SparkRunner";

    public static void main(final String[] args) throws IOException {
        MPipeline.main(pipelineArgs(args, System.getenv(), configClassLoader()));
    }

    /**
     * Where the jars of {@code jar_uris} are looked up: Spark adds them to the class loader it sets as the
     * thread's context one, which need not be the one that loaded this class (the bundled jar may sit on the
     * driver's own classpath).
     */
    private static ClassLoader configClassLoader() {
        final ClassLoader context = Thread.currentThread().getContextClassLoader();
        return context != null ? context : MPipelineProcedure.class.getClassLoader();
    }

    /**
     * The arguments {@link MPipeline#main} runs with: the fixed config, {@code SparkRunner} unless the given
     * arguments name a runner, then the given arguments (none from a procedure; pipeline options when the class
     * is submitted by hand).
     */
    static String[] pipelineArgs(final String[] args, final Map<String, String> env, final ClassLoader classLoader) throws IOException {
        final List<String> given = args == null ? List.of() : List.of(args);
        boolean runner = false;
        for(final String arg : given) {
            final String name = optionName(arg);
            if("config".equals(name)) {
                throw new IllegalArgumentException("--config is not accepted here: the config of a procedure is the one fixed"
                        + " where it is created (" + ENV_CONFIG + ", or " + CONFIG_RESOURCES.getFirst() + " on the classpath)");
            }
            runner = runner || "runner".equals(name);
        }

        final List<String> pipelineArgs = new ArrayList<>();
        if(!runner) {
            pipelineArgs.add("--runner=" + DEFAULT_RUNNER);
        }
        pipelineArgs.add("--config=" + fixedConfig(env, classLoader));
        pipelineArgs.addAll(given);
        return pipelineArgs.toArray(new String[0]);
    }

    private static String optionName(final String arg) {
        if(arg == null || !arg.startsWith("--")) {
            return null;
        }
        final int eq = arg.indexOf('=');
        return eq < 0 ? arg.substring(2) : arg.substring(2, eq);
    }

    private static String fixedConfig(final Map<String, String> env, final ClassLoader classLoader) throws IOException {
        final String fromEnv = env == null ? null : env.get(ENV_CONFIG);
        if(fromEnv != null && !fromEnv.isBlank()) {
            LOG.info("config: from the {} environment variable", ENV_CONFIG);
            return fromEnv.strip();
        }

        // one file reached through a parent and a child class loader is listed twice: it is still one config
        final Map<String, URL> byLocation = new LinkedHashMap<>();
        for(final String name : CONFIG_RESOURCES) {
            for(final URL url : Collections.list(classLoader.getResources(name))) {
                byLocation.putIfAbsent(url.toExternalForm(), url);
            }
        }
        final List<URL> found = new ArrayList<>(byLocation.values());
        if(found.isEmpty()) {
            throw new IllegalStateException("no config: a procedure fixes its config where it is created. Set the property"
                    + " spark.dataproc.driverEnv." + ENV_CONFIG + " in the procedure's OPTIONS(properties=[...]) to a config"
                    + " location (gs://..., a Parameter Manager version) or to data:<base64 of the config>, or add a jar"
                    + " holding " + CONFIG_RESOURCES.getFirst() + " to jar_uris");
        }
        if(found.size() > 1) {
            // which one wins would depend on the order of the classpath
            throw new IllegalStateException("more than one config on the classpath: " + found
                    + ". Keep a single one of " + CONFIG_RESOURCES + " among the jars in jar_uris");
        }
        LOG.info("config: from the classpath, {}", found.getFirst());
        try(final InputStream is = found.getFirst().openStream()) {
            return new String(is.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

}
