package com.mercari.solution.server.dataflow;

import com.google.cloud.ServiceOptions;
import com.google.cloud.logging.LogEntry;
import com.google.dataflow.v1beta3.Job;
import com.google.dataflow.v1beta3.JobMessage;
import com.google.dataflow.v1beta3.JobMessageImportance;
import com.google.dataflow.v1beta3.JobState;
import com.google.dataflow.v1beta3.JobView;
import com.google.dataflow.v1beta3.ListJobsRequest;
import com.mercari.solution.server.ServerVersion;
import com.mercari.solution.server.launch.LaunchDefaults;
import com.mercari.solution.util.cloud.google.DataflowUtil;
import com.mercari.solution.util.cloud.google.LoggingUtil;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Read-only Dataflow job diagnostics shared by the agent tools and the MCP tools.
 * All methods return LLM-consumable text and never throw: failures come back as ERROR strings.
 */
public class DataflowJobReader {

    public static final String VERSION_LABEL = "mercari-pipeline-version";

    private static final String RUNNER = "dataflow";

    // Dataflow job ids look like 2026-07-17_22_25_11-1234567890123456789
    private static final Pattern JOB_ID_PATTERN = Pattern
            .compile("^\\d{4}-\\d{2}-\\d{2}_\\d{2}_\\d{2}_\\d{2}-\\d+$");

    private static final int NAME_SEARCH_LIMIT = 200;
    private static final int MAX_JOB_MESSAGES = 100;
    private static final int MAX_LOG_ENTRIES = 300;
    private static final int MAX_CONFIG_LENGTH = 8000;

    public static String getJob(final String jobIdOrName, final String projectArg, final String regionArg) {
        return getJob(jobIdOrName, projectArg, regionArg, true);
    }

    /** {@code withConfig = false}: the status alone — what a caller polling for completion needs, without the config text each time. */
    public static String getJob(final String jobIdOrName, final String projectArg, final String regionArg, final boolean withConfig) {
        try {
            final String project = resolveProject(projectArg);
            final String region = resolveRegion(regionArg);
            final Job job = resolveJob(jobIdOrName, project, region);
            if (job == null) {
                return jobNotFoundMessage(jobIdOrName, project, region);
            }

            final StringBuilder result = new StringBuilder(DataflowUtil.formatJob(job));
            appendVersionSkewNote(result, job);
            if (!withConfig) {
                return result.toString();
            }

            final String config = DataflowUtil.getPipelineOption(job, "config");
            if (config != null && !config.isBlank()) {
                result.append(formatTemplateArgs(config));
                result.append("\n## Pipeline config (from job parameters)\n```yaml\n");
                if (config.length() > MAX_CONFIG_LENGTH) {
                    result.append(config, 0, MAX_CONFIG_LENGTH).append("\n... (truncated)\n");
                } else {
                    result.append(config).append("\n");
                }
                result.append("```\n");
            } else if (DataflowUtil.isStarting(job.getCurrentState())) {
                result.append("\n(the job has not started yet: its pipeline parameters, including the config, appear once it leaves the ")
                        .append(job.getCurrentState().name()).append(" state)\n");
            } else {
                result.append("\nNo 'config' parameter found on the job "
                        + "(the job may not have been launched from a mercari/pipeline flex template).\n");
            }
            return result.toString();
        } catch (final Throwable e) {
            return "ERROR: failed to get Dataflow job: " + e.getMessage();
        }
    }

    public static String listJobErrors(final String jobIdOrName, final String projectArg, final String regionArg) {
        try {
            final String project = resolveProject(projectArg);
            final String region = resolveRegion(regionArg);
            final Job job = resolveJob(jobIdOrName, project, region);
            if (job == null) {
                return jobNotFoundMessage(jobIdOrName, project, region);
            }

            final StringBuilder result = new StringBuilder(DataflowUtil.formatJob(job));
            appendVersionSkewNote(result, job);
            result.append("\n");

            final List<JobMessage> messages = DataflowUtil.listJobMessages(
                    project, region, job.getId(), JobMessageImportance.JOB_MESSAGE_ERROR, MAX_JOB_MESSAGES);
            result.append("## Job messages (severity ERROR and above)\n");
            if (messages.isEmpty()) {
                result.append("No error job messages.\n");
            } else {
                result.append(DataflowUtil.formatJobMessages(messages));
            }
            result.append("\n");

            final Instant startTime = job.hasCreateTime()
                    ? DataflowUtil.toInstant(job.getCreateTime())
                    : null;
            try {
                final List<LogEntry> entries = LoggingUtil.listEntries(
                        project,
                        LoggingUtil.createDataflowErrorLogFilter(job.getId(), startTime),
                        MAX_LOG_ENTRIES);
                result.append(LoggingUtil.summarizeErrorLogs(entries));
            } catch (final Exception e) {
                result.append("## Worker error logs\n")
                        .append("Failed to read Cloud Logging entries: ").append(e.getMessage()).append("\n");
            }

            result.append("\nIf the output above contains Java stack traces with com.mercari.solution frames, "
                    + "pass the stack trace text to the resolveStackTrace tool to see the failing source code.\n");
            return result.toString();
        } catch (final Throwable e) {
            return "ERROR: failed to list Dataflow job errors: " + e.getMessage();
        }
    }

    public static String listRecentFailedJobs(final Integer hours, final String projectArg, final String regionArg) {
        try {
            final String project = resolveProject(projectArg);
            final String region = resolveRegion(regionArg);
            final int windowHours = Optional.ofNullable(hours).filter(h -> h > 0).orElse(24);
            final Instant threshold = Instant.now().minus(windowHours, ChronoUnit.HOURS);

            final List<Job> failed = DataflowUtil
                    .listJobs(project, region, ListJobsRequest.Filter.TERMINATED, NAME_SEARCH_LIMIT)
                    .stream()
                    .filter(job -> JobState.JOB_STATE_FAILED.equals(job.getCurrentState()))
                    .filter(job -> job.hasCreateTime()
                            && DataflowUtil.toInstant(job.getCreateTime()).isAfter(threshold))
                    .toList();
            if (failed.isEmpty()) {
                return String.format("No failed Dataflow jobs in the last %d hours (project=%s, region=%s).",
                        windowHours, project, region);
            }
            return String.format("## Failed Dataflow jobs in the last %d hours (project=%s, region=%s)%n",
                    windowHours, project, region)
                    + DataflowUtil.formatJobs(failed)
                    + "\nUse listJobErrors with a job id to see why a job failed.";
        } catch (final Throwable e) {
            return "ERROR: failed to list Dataflow jobs: " + e.getMessage();
        }
    }

    /** The job for an id or exact name (active jobs first), full view; null when not found. */
    public static Job resolve(final String jobIdOrName, final String project, final String region) throws Exception {
        return resolveJob(jobIdOrName, project, region);
    }

    private static Job resolveJob(final String jobIdOrName, final String project, final String region)
            throws Exception {

        if (jobIdOrName == null || jobIdOrName.isBlank()) {
            throw new IllegalArgumentException("job id or job name is required");
        }
        final String key = jobIdOrName.trim();
        if (JOB_ID_PATTERN.matcher(key).matches()) {
            return DataflowUtil.getJob(project, region, key, JobView.JOB_VIEW_ALL);
        }
        // active jobs first (running / queued / pending): a job launched a moment ago is found even when the
        // project has more terminated jobs than the search limit covers
        Job byName = DataflowUtil.findJobByName(project, region, key, com.google.dataflow.v1beta3.ListJobsRequest.Filter.ACTIVE, NAME_SEARCH_LIMIT);
        if (byName == null) {
            byName = DataflowUtil.findJobByName(project, region, key, NAME_SEARCH_LIMIT);
        }
        if (byName == null) {
            // a job launched a moment ago (QUEUED in the Flex Template launcher) is missing from the regional
            // list although its name is already taken: the aggregated list has it
            try {
                byName = DataflowUtil.findActiveJobByNameAggregated(project, region, key, NAME_SEARCH_LIMIT);
            } catch (final Exception e) {
                // the regional answer stands (e.g. no permission to list across regions)
            }
        }
        if (byName == null) {
            return null;
        }
        // listJobs returns summary views; re-fetch with full view for pipeline options
        return DataflowUtil.getJob(project, region, byName.getId(), JobView.JOB_VIEW_ALL);
    }

    /**
     * The template args of a job's config as their own short section: the config text below it may be cut, and
     * the args are what a caller checks a launch against. Empty when the config declares none.
     * <p>
     * The values are listed as the job's config holds them and are never evaluated: whoever launched the job wrote
     * that text, and evaluating its templates here would run it with the server's identity (access tokens,
     * secrets). A config launched through this server already holds its resolved values, except the args that
     * read the environment ({@code ${env.<NAME>}}): the server leaves those to the process that runs the config,
     * so they are listed as declared and said to be so.
     */
    static String formatTemplateArgs(final String config) {
        try {
            final com.google.gson.JsonObject json = com.mercari.solution.config.Config
                    .convertConfigJson(config, com.mercari.solution.config.Config.Format.unknown);
            final java.util.Map<String, String> args = com.mercari.solution.config.Config.declaredArgs(json);
            if (args.isEmpty()) {
                return "";
            }
            final StringBuilder sb = new StringBuilder("\n## Template args (the values the job was launched with)\n");
            args.forEach((name, value) -> sb.append("- ").append(name).append(": ").append(value).append("\n"));
            if (args.values().stream().anyMatch(value -> value != null && value.contains("${")
                    && (value.contains("env.") || value.contains("env[")))) {
                sb.append("\nAn arg that reads `${env.<NAME>}` is shown as declared, not as a value: the process that")
                        .append(" loaded the config (on Dataflow the Flex Template launcher) resolved it from its own")
                        .append(" environment, where a variable that is not set takes the default after `!`.\n");
            }
            return sb.toString();
        } catch (final Throwable e) {
            return "";
        }
    }

    private static void appendVersionSkewNote(final StringBuilder result, final Job job) {
        final String jobVersion = job.getLabelsMap().get(VERSION_LABEL);
        final String serverVersion = ServerVersion.get();
        if (jobVersion != null && serverVersion != null && !jobVersion.equals(serverVersion)) {
            result.append("- NOTE: this job was launched from version '").append(jobVersion)
                    .append("' but this server (and its bundled source code) is version '")
                    .append(serverVersion)
                    .append("'. Source line numbers may not match the job exactly.\n");
        }
    }

    /** The one "not found" answer of every job tool: an ERROR, like the other failures. */
    public static String jobNotFoundMessage(final String jobIdOrName, final String project, final String region) {
        return String.format("ERROR: Dataflow job not found: '%s' (project=%s, region=%s). "
                        + "Specify a job id or the exact job name; a job launched a moment ago is found most reliably "
                        + "by the id its launch returned.",
                jobIdOrName, project, region);
    }

    public static String resolveProject(final String projectArg) {
        if (projectArg != null && !projectArg.isBlank()) {
            return projectArg.trim();
        }
        final String env = LaunchDefaults.get().fromEnv(RUNNER, LaunchDefaults.KEY_PROJECT);
        if (env != null && !env.isBlank()) {
            return env.trim();
        }
        final String defaultProject = ServiceOptions.getDefaultProjectId();
        if (defaultProject != null) {
            return defaultProject;
        }
        throw new IllegalArgumentException(
                "project could not be resolved: pass it explicitly or set "
                        + LaunchDefaults.envName(RUNNER, LaunchDefaults.KEY_PROJECT));
    }

    public static String resolveRegion(final String regionArg) {
        if (regionArg != null && !regionArg.isBlank()) {
            return regionArg.trim();
        }
        final String env = LaunchDefaults.get().fromEnv(RUNNER, LaunchDefaults.KEY_REGION);
        if (env != null && !env.isBlank()) {
            return env.trim();
        }
        throw new IllegalArgumentException(
                "region could not be resolved: pass it explicitly or set "
                        + LaunchDefaults.envName(RUNNER, LaunchDefaults.KEY_REGION));
    }

}
