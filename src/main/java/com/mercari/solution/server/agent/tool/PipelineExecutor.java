package com.mercari.solution.server.agent.tool;

import dev.langchain4j.agent.tool.P;
import dev.langchain4j.agent.tool.Tool;

import java.util.Map;

/**
 * Agent tool {@code runPipeline}: wrapper of the MCP tool {@code run-pipeline}. An agent that offers it needs a
 * policy that asks the user before a run that is not dry (see {@code ToolApproval}).
 */
public class PipelineExecutor {

    public static final String NAME = "runPipeline";

    @Tool(name = NAME, value = """
        Validate and dry-run a pipeline configuration.
        Use this tool to check if a pipeline config is valid.
        The tool returns the validation result including any errors.
        A run that is not dry (dryRun false) waits until the user approves it.
    """)
    public String execute(
            @P(name = "config", description = "Pipeline configuration content in YAML format") String config,
            @P(name = "dryRun",  description = "If true, only validate without executing. Set to true for validation.") boolean dryRun,
            @P(name = "args", description = "Optional template arguments as JSON string", required = false) String args) {
        final Map<String, Object> arguments = McpToolBridge.args("config", config, "dryRun", dryRun, "args", args);
        return dryRun
                ? McpToolBridge.call("run-pipeline", arguments, "SUCCESS: ")
                : McpToolBridge.callApproved("run-pipeline", arguments, "SUCCESS: ");
    }

    public static PipelineExecutor create() {
        return new PipelineExecutor();
    }

}
