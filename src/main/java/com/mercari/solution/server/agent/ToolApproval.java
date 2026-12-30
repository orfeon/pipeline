package com.mercari.solution.server.agent;

import com.google.common.hash.Hashing;
import com.mercari.solution.config.Config;
import com.mercari.solution.server.agent.tool.McpToolBridge;
import com.mercari.solution.server.agent.tool.PipelineExecutor;
import com.mercari.solution.server.agent.tool.PipelineLauncher;
import dev.langchain4j.exception.ToolArgumentsException;
import dev.langchain4j.service.tool.policy.PendingToolCall;
import dev.langchain4j.service.tool.policy.RequestedToolCall;
import dev.langchain4j.service.tool.policy.ToolApprovalDecision;
import dev.langchain4j.service.tool.policy.ToolApprovalRequest;
import dev.langchain4j.service.tool.policy.ToolApprovalResponse;
import dev.langchain4j.service.tool.policy.ToolCallPolicy;
import dev.langchain4j.service.tool.policy.ToolCallPolicyDecision;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * The tool calls of the Pipeline Builder agent that run only after the user approved them.
 *
 * <p>The agent reads text that other people wrote (job logs, configs, records), so a model can be talked into a call
 * the user never asked for. The calls that act outside the conversation — launching a job, running a pipeline for
 * real — therefore wait until the user saw them in the builder and approved them. Everything else (docs, source code,
 * job lookups, dry runs) runs at once, but it may only read: see {@link McpToolBridge#call}.
 *
 * <p>LangChain4j suspends a model turn that holds such a call: none of the turn's calls run, and the turn is marked
 * with a request for approval. The server keeps no conversation, so the request travels with the turn in the history
 * the browser keeps ({@link AgentHistory}) and comes back with the ids of the calls the user approved. That history is
 * the user's own, and the user can run and launch configs without the agent too: the approval protects the user from
 * the model, not the server from the user.
 */
final class ToolApproval {

    /** What the user has to approve. A call of any other tool runs at once. */
    static final ToolCallPolicy POLICY = ToolCallPolicy.forEachToolCall((call, request) -> switch (call.toolName()) {
        case PipelineLauncher.NAME -> requireApproval(call,
                "Submits a job that runs this config: it reads from its sources and writes to its sinks.");
        case PipelineExecutor.NAME -> checkRun(call);
        default -> ToolCallPolicyDecision.allow();
    });

    /** Added to the reason when the call names the place of a config. */
    static final String REFERENCE = "The config below is only a reference: "
            + "check what it holds before you approve, because it is not shown here.";

    /** The result the model gets for a run that does not say whether it is a dry run: it can repeat the call. */
    static final String UNCLEAR_RUN = "ERROR: the call did not run. Set dryRun to true to validate the config only, "
            + "or to false to run it for real, which the user has to approve.";

    /** The result the model gets for a call the user rejected. */
    static final String REJECTED = "REJECTED: the user did not approve this call, so it did not run. "
            + "Do not make the call again on your own; ask the user what to change.";

    /** The result the model gets for the calls of a turn that still waited when the user wrote a new message. */
    static final String SKIPPED = "NOT RUN: the user wrote the next message instead of approving, "
            + "so no call of this turn ran.";

    /** The result the model gets for the calls of a turn when an error came before any of them ran. */
    static final String FAILED = "NOT RUN: an error occurred before any call of this turn ran.";

    /** The result the model gets for the calls of a request that was answered before ({@link #claim}). */
    static final String ANSWERED_BEFORE = "UNKNOWN: this request for approval was answered before, so the call did not "
            + "run again. It may have run the first time: check that before you repeat it.";

    private static final int MAX_ANSWERED = 10_000;

    /** Digests of the latest requests that were answered. */
    private static final Set<String> ANSWERED = Collections.newSetFromMap(new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(final Map.Entry<String, Boolean> eldest) {
            return size() > MAX_ANSWERED;
        }
    });

    private ToolApproval() {
    }

    /** A dry run may run at once. Only a plain {@code true} makes one: the arguments are what the model wrote. */
    private static ToolCallPolicyDecision checkRun(final RequestedToolCall call) {
        final Object dryRun = argument(call, "dryRun");
        if (Boolean.TRUE.equals(dryRun)) {
            return ToolCallPolicyDecision.allow();
        }
        if (Boolean.FALSE.equals(dryRun)) {
            return requireApproval(call,
                    "Runs this config on the server, not as a dry run: it reads from its sources and writes to its sinks.");
        }
        return ToolCallPolicyDecision.deny(UNCLEAR_RUN);
    }

    /** The user can judge only what the builder shows, so the reason says when that is not the config itself. */
    private static ToolCallPolicyDecision requireApproval(final RequestedToolCall call, final String reason) {
        return ToolCallPolicyDecision.requireApproval(
                argument(call, "config") instanceof String config && Config.isReference(config)
                        ? reason + " " + REFERENCE : reason);
    }

    /** An argument as the model wrote it, null when there is none or the arguments cannot be read. */
    private static Object argument(final RequestedToolCall call, final String name) {
        try {
            return call.toolArgumentsAsMap().get(name);
        } catch (final ToolArgumentsException e) {
            return null;
        }
    }

    /** Whether the user approved the call: only a call whose id came back is approved. */
    static boolean isApproved(final PendingToolCall call, final Set<String> approvedIds) {
        return approvedIds.contains(call.toolExecutionRequest().id());
    }

    /** The user's decisions: the calls with these ids are approved, every other call that waits is rejected. */
    static ToolApprovalResponse decide(final ToolApprovalRequest request, final Set<String> approvedIds) {
        return request.decide(call -> isApproved(call, approvedIds)
                ? ToolApprovalDecision.approve()
                : ToolApprovalDecision.reject(REJECTED));
    }

    /**
     * Takes the one answer a request gets, so that an approved call runs once. LangChain4j ensures this by taking the
     * request off the stored conversation, but here the browser keeps the conversation and could send an answered
     * request again: from a second tab, or after a reload while the answer was on its way. Only this server instance
     * remembers the answered requests.
     *
     * @return false when the request was answered before
     */
    static boolean claim(final ToolApprovalRequest request) {
        // a request has an id of its own in its JSON, so two requests for the same calls are told apart
        final String digest = Hashing.sha256().hashString(request.toJson(), StandardCharsets.UTF_8).toString();
        synchronized (ANSWERED) {
            return ANSWERED.add(digest);
        }
    }

}
