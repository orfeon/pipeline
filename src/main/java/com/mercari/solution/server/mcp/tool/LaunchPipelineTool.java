package com.mercari.solution.server.mcp.tool;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.mercari.solution.server.api.LaunchService;
import io.modelcontextprotocol.modern.server.McpRequestContext;
import io.modelcontextprotocol.modern.McpSchema;
import jakarta.servlet.ServletContext;

/**
 * MCP counterpart of {@code POST /api/launch}: submit a config to a runner / environment target
 * (Dataflow Flex Template, Cloud Run Job / Worker Pool of the direct or prism image, Dataproc Serverless).
 */
@Tool.Module(
    name = "launch-pipeline",
    readOnly = false, idempotent = false, openWorld = true, longRunning = true,
    title = "Launch Pipeline",
    description = """
        Submit a pipeline config to an execution target and return the created job:
        runner 'dataflow' (environment 'flexTemplate', default) launches a Dataflow Flex Template job;
        runner 'direct' launches a pre-created Cloud Run Job ('cloudRunJob', default) or creates a Cloud Run
        Worker Pool ('cloudRunWorkerPool') from the direct (DirectRunner) image; runner 'prism' does the same
        with the prism image (Beam's portable local runner — prefer it over 'direct' for pipelines with keyed
        stages over coarse or global keys, e.g. feature transforms; it runs in memory, so keep the input to
        what the job's memory holds); runner 'spark' submits a Dataproc Serverless batch.
        Validate first (run-pipeline with dryRun=true), then launch; afterwards follow the job with
        get-job / get-job-progress / get-job-logs / list-job-errors (pass the returned job id, or the execution name for Cloud Run).
        Launch parameters not given are resolved from the config's options, then the server's
        MERCARI_PIPELINE_LAUNCH[_<RUNNER>]_<KEY> environment, then the server's own project / region.
        Returns {status: 'ok', job: {runner, environment, id, name, project, location, state, consoleUrl,
        args, ...}}: the job id is 'job.id', and 'job.args' holds the template arguments the job runs with
        (the config's defaults overridden by 'args'). A failure returns {status: 'error', error: <the reason>}
        ('code' when the target API refused the request, e.g. ALREADY_EXISTS for a job name still in use;
        'causes' for an unexpected failure, and its 'stackTrace' only with debug=true).
        """,
    inputSchema = """
        {
          "type": "object",
          "properties": {
            "config": {
              "type": "string",
              "description": "Definition of pipeline. YAML or JSON format."
            },
            "runner": {
              "type": "string",
              "description": "dataflow | direct | prism | spark"
            },
            "environment": {
              "type": "string",
              "description": "flexTemplate (dataflow) | cloudRunJob | cloudRunWorkerPool (direct, prism) | dataprocServerless (spark). Defaults to the runner's default environment."
            },
            "parameters": {
              "type": "object",
              "description": "Launch parameters: project, region, jobName; dataflow: templateLocation, serviceAccount, workerMachineType, numWorkers, maxNumWorkers, ...; cloudRunJob: jobName (Cloud Run Job), taskTimeout, taskCount, env, wait (seconds to wait for completion); cloudRunWorkerPool: image, serviceAccount, cpu, memory, instances; dataprocServerless: jars, version, serviceAccount, subnetwork."
            },
            "args": {
              "type": ["object", "string"],
              "description": "Template arguments as a JSON object or JSON text. The config refers to them as ${args.<name>} (a bare ${name} is not substituted); values default from the config's own args block, and a placeholder left without a value is refused before launching."
            },
            "debug": {
              "type": "boolean",
              "description": "Include the stack trace of an unexpected launch failure in the answer. Default false."
            }
          },
          "required": ["config", "runner"]
        }
        """,
    outputSchema = """
        {
          "type": "object",
          "properties": {
            "status": { "type": "string" },
            "job": { "type": "object", "description": "the launched job: runner, environment, id, name, project, location, state, consoleUrl, args; with system.state also systemState (store, cursors {name: {type, from, until, moved}}, commit, onFailures, skipped, waited, notWaited, preview): the ranges as the server read the store, a preview of what the job will read itself" },
            "error": { "type": "string", "description": "the reason of a failed launch" },
            "code": { "type": "string", "description": "the target API's status code when it refused the request (ALREADY_EXISTS, ...)" }
          },
          "required": ["status"]
        }
        """
)
public class LaunchPipelineTool implements Tool {

    private static final Gson GSON = new Gson();

    @Override
    public void init(final ServletContext servletContext) {
    }

    @Override
    public McpSchema.CallToolResult sync(
            final McpRequestContext ctx,
            final McpSchema.CallToolRequest request) {

        final Object config = request.arguments().get("config");
        final Object runner = request.arguments().get("runner");
        if (config == null || runner == null) {
            return Tool.result("launch-pipeline mcp tool requires config and runner parameters", true);
        }
        final JsonObject response = new JsonObject();
        try {
            final JsonObject launch = new JsonObject();
            launch.addProperty("runner", runner.toString());
            final Object environment = request.arguments().get("environment");
            if (environment != null) launch.addProperty("environment", environment.toString());
            final Object parameters = request.arguments().get("parameters");
            if (parameters != null) launch.add("parameters", toJsonObject(parameters, "parameters"));
            final Object args = request.arguments().get("args");
            if (args != null) launch.add("args", toJsonObject(args, "args"));
            final JsonObject job = LaunchService.launchJob(config.toString(), null, launch, null);
            response.addProperty("status", "ok");
            response.add("job", job);
            return Tool.result(response.toString(), false);
        } catch (final Throwable e) {
            response.addProperty("status", "error");
            // the reason alone in 'error'; an unexpected failure's cause chain in its own field, its stack trace on request
            final JsonObject error = LaunchService.launchError(e);
            response.addProperty("error", error.get("message").getAsString());
            final Object debug = request.arguments().get("debug");
            if (debug == null || !Boolean.parseBoolean(debug.toString())) {
                error.remove("stackTrace"); // most of a failure's text, and of no use to a caller that reads the reason
            }
            for (final String key : new String[]{"code", "name", "module", "causes", "stackTrace"}) {
                if (error.has(key)) response.add(key, error.get(key));
            }
            return Tool.result(response.toString(), true);
        }
    }

    static JsonObject toJsonObject(final Object value, final String name) {
        try {
            final com.google.gson.JsonElement element = value instanceof String s ? JsonParser.parseString(s) : JsonParser.parseString(GSON.toJson(value));
            if (!element.isJsonObject()) throw new IllegalArgumentException("not a JSON object");
            return element.getAsJsonObject();
        } catch (final RuntimeException e) {
            throw new IllegalArgumentException("launch parameter '" + name + "' must be a JSON object: " + e.getMessage());
        }
    }

}
