package com.mercari.solution.config;

import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import freemarker.template.SimpleScalar;
import freemarker.template.TemplateHashModel;
import freemarker.template.TemplateModel;
import freemarker.template.TemplateModelException;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The environment variables a config may read, as {@code ${env.<NAME>}} inside an {@code args} value.
 * <p>
 * The same config and args then run differently per process: the tasks of a Cloud Batch job or a Cloud Run job
 * execution share their config and args and differ only in the task index their environment carries.
 * <p>
 * Only an allow-list is readable — the task variables the batch platforms set, the parameters of a BigQuery
 * stored procedure for Apache Spark ({@link #PROC_PARAM_PREFIX}), and names starting with {@link #PREFIX} that
 * an operator sets on purpose. A config is not always written by whoever runs the process (the server validates
 * and launches configs its callers send), and resolved args are logged and written back into the config text,
 * so the rest of the environment (tokens, webhook urls, credentials) stays out of reach.
 */
public final class ArgsEnv {

    /** Variables an operator exposes to configs carry this prefix. */
    public static final String PREFIX = "MPIPELINE_ENV_";

    /**
     * BigQuery hands the input parameters of a stored procedure for Apache Spark to the Spark application as
     * {@code BIGQUERY_PROC_PARAM.<parameter name>}, JSON encoded. Read as {@code ${env.BIGQUERY_PROC_PARAM.<name>}}.
     * <p>
     * Unlike the other readable variables these are set by whoever calls the procedure, not by whoever deployed
     * it, and the procedure runs with the identity of its connection: a value is data, held to the same rule as
     * the request args of serve mode ({@link Config#isPlainArgText}).
     */
    public static final String PROC_PARAM_PREFIX = "BIGQUERY_PROC_PARAM.";

    // env.BIGQUERY_PROC_PARAM.<name>: FreeMarker reads the dot as a nested hash
    private static final String PROC_PARAM_HASH = PROC_PARAM_PREFIX.substring(0, PROC_PARAM_PREFIX.length() - 1);

    /** Set by the platform in each task of a job. */
    static final Set<String> PLATFORM_NAMES = Set.of(
            // Cloud Batch
            "BATCH_TASK_INDEX",
            "BATCH_TASK_COUNT",
            "BATCH_TASK_RETRY_ATTEMPT",
            // Cloud Run jobs
            "CLOUD_RUN_JOB",
            "CLOUD_RUN_EXECUTION",
            "CLOUD_RUN_TASK_INDEX",
            "CLOUD_RUN_TASK_ATTEMPT",
            "CLOUD_RUN_TASK_COUNT",
            // Kubernetes indexed Job
            "JOB_COMPLETION_INDEX",
            // AWS Batch
            "AWS_BATCH_JOB_ID",
            "AWS_BATCH_JOB_ATTEMPT",
            "AWS_BATCH_JOB_ARRAY_INDEX",
            "AWS_BATCH_JOB_ARRAY_SIZE");

    /** The variables that tell a process how many tasks its job runs. */
    static final List<String> TASK_COUNT_NAMES = List.of(
            "BATCH_TASK_COUNT",
            "CLOUD_RUN_TASK_COUNT",
            "AWS_BATCH_JOB_ARRAY_SIZE");

    private ArgsEnv() {}

    /**
     * What to tell the operator when this process is one of several tasks of a job and its config reads nothing
     * from the environment: every task then runs the same pipeline on the same input. Null when there is
     * nothing to say. A warning and not an error — tasks that compete for a shared queue are meant to be alike.
     */
    public static String sameWorkWarning(final Map<String, String> env, final Config config) {
        if(env == null || config == null || Boolean.TRUE.equals(config.getEmpty()) || config.readsEnvironment()) {
            return null;
        }
        for(final String name : TASK_COUNT_NAMES) {
            final Integer count = taskCount(env, name);
            if(count != null && count > 1) {
                return "This process is one of " + count + " tasks (" + name + "=" + count + ") and its config reads no"
                        + " environment variable: every task runs the same pipeline on the same input. Unless the tasks"
                        + " are meant to compete for the same input (a queue), make the config select a part per task with"
                        + " an arg that reads the task's environment, e.g. taskIndex: \"${env."
                        + name.replace("TASK_COUNT", "TASK_INDEX").replace("ARRAY_SIZE", "ARRAY_INDEX") + "!'0'}\","
                        + " and write to a destination per task";
            }
        }
        return null;
    }

    /**
     * How many tasks the job of this process runs, as its platform tells it. Null when no platform variable
     * says: a process that is not a task of such a job.
     */
    static Integer taskCount(final Map<String, String> env) {
        if(env == null) {
            return null;
        }
        Integer tasks = null;
        for(final String name : TASK_COUNT_NAMES) {
            final Integer count = taskCount(env, name);
            if(count != null && (tasks == null || count > tasks)) {
                tasks = count;
            }
        }
        return tasks;
    }

    private static Integer taskCount(final Map<String, String> env, final String name) {
        final String value = env.get(name);
        if(value == null) {
            return null;
        }
        try {
            return Integer.parseInt(value.strip());
        } catch (final NumberFormatException e) {
            return null;
        }
    }

    public static boolean isReadable(final String name) {
        if(name == null) {
            return false;
        }
        return PLATFORM_NAMES.contains(name)
                || (name.startsWith(PREFIX) && name.length() > PREFIX.length())
                || isProcParam(name);
    }

    private static boolean isProcParam(final String name) {
        return name.startsWith(PROC_PARAM_PREFIX) && name.length() > PROC_PARAM_PREFIX.length();
    }

    /**
     * The value of a procedure parameter out of its JSON encoding: a string without its quotes, a number or a
     * boolean as its text, null for a NULL parameter (it reads as a variable that is not set). Anything else
     * (an array, a struct) is left as its JSON text.
     */
    static String decodeProcParam(final String value) {
        final String text = value.strip();
        if("null".equals(text)) {
            return null;
        }
        if(text.startsWith("\"")) {
            try {
                final JsonElement json = JsonParser.parseString(text);
                if(json.isJsonPrimitive() && json.getAsJsonPrimitive().isString()) {
                    return json.getAsString();
                }
            } catch (final RuntimeException e) {
                // not a JSON string after all: taken as written
            }
        }
        return text;
    }

    /** The readable variables of this process. */
    public static Map<String, String> process() {
        return readable(System.getenv());
    }

    static Map<String, String> readable(final Map<String, String> env) {
        final Map<String, String> readable = new LinkedHashMap<>();
        if(env == null) {
            return readable;
        }
        for(final Map.Entry<String, String> entry : env.entrySet()) {
            if(isReadable(entry.getKey()) && entry.getValue() != null) {
                readable.put(entry.getKey(), entry.getValue());
            }
        }
        return readable;
    }

    static String describeReadable() {
        return "names starting with " + PREFIX + ", BigQuery procedure parameters (" + PROC_PARAM_PREFIX
                + "<name>) and the platform task variables ("
                + PLATFORM_NAMES.stream().sorted().collect(Collectors.joining(", ")) + ")";
    }

    /**
     * {@code env} in the template of one args value. It records what the template read, which is how an arg is
     * known to depend on the environment, and it cannot be enumerated.
     */
    static final class Model implements TemplateHashModel {

        private final Map<String, String> env;
        private final Set<String> read = new LinkedHashSet<>();
        private final Set<String> missing = new LinkedHashSet<>();

        Model(final Map<String, String> env) {
            this.env = readable(env);
        }

        @Override
        public TemplateModel get(final String name) throws TemplateModelException {
            if(PROC_PARAM_HASH.equals(name)) {
                return new TemplateHashModel() {
                    @Override
                    public TemplateModel get(final String parameter) throws TemplateModelException {
                        return read(PROC_PARAM_PREFIX + parameter);
                    }

                    @Override
                    public boolean isEmpty() {
                        return false;
                    }
                };
            }
            return read(name);
        }

        private TemplateModel read(final String name) throws TemplateModelException {
            if(!isReadable(name)) {
                // refused whether or not the template gives a default: falling back silently would hide the mistake
                throw new TemplateModelException("environment variable " + name + " is not readable from a config: only "
                        + describeReadable() + " are");
            }
            read.add(name);
            String value = env.get(name);
            if(value != null && isProcParam(name)) {
                value = decodeProcParam(value);
                if(!Config.isPlainArgText(value)) {
                    // the value itself stays out of the message: it is the caller's, and may be the attack
                    throw new TemplateModelException("environment variable " + name + " must be a plain value: a procedure"
                            + " parameter read into args must not hold any of " + Config.NON_PLAIN_ARG_CHARACTERS);
                }
            }
            if(value == null) {
                missing.add(name);
                return null;
            }
            return new SimpleScalar(value);
        }

        @Override
        public boolean isEmpty() {
            return false;
        }

        /** True when the template read a variable, set or not. */
        boolean wasRead() {
            return !read.isEmpty();
        }

        /** The variables the template read that are not set. */
        Set<String> missing() {
            return missing;
        }

        @Override
        public String toString() {
            return "env";
        }

    }

}
