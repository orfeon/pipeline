package com.mercari.solution.server.agent;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.mercari.solution.server.agent.tool.CodeReader;
import com.mercari.solution.server.agent.tool.JobTools;
import com.mercari.solution.server.agent.tool.DocsReader;
import com.mercari.solution.server.agent.tool.FeatureValidator;
import com.mercari.solution.server.agent.tool.PipelineLauncher;
import com.mercari.solution.server.agent.tool.PipelineExecutor;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.memory.ChatMemory;
import dev.langchain4j.memory.chat.MessageWindowChatMemory;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.input.Prompt;
import dev.langchain4j.model.input.PromptTemplate;
import dev.langchain4j.service.AiServices;
import dev.langchain4j.service.Result;
import dev.langchain4j.service.SystemMessage;
import dev.langchain4j.service.UserMessage;
import dev.langchain4j.service.V;
import dev.langchain4j.service.tool.ToolErrorHandlerResult;
import dev.langchain4j.service.tool.ToolExecutionErrorHandler;
import dev.langchain4j.service.tool.policy.PendingToolCall;
import dev.langchain4j.service.tool.policy.ToolApprovalRequest;
import dev.langchain4j.service.tool.policy.ToolApprovalResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * The agent of the Pipeline Builder. The server keeps no conversation: a request brings the history the browser
 * stored ({@link AgentHistory}), and the answer is the messages to append to it.
 *
 * <p>A request is one of two things: a new message of the user (the last message of the history), or the user's
 * decision about the tool calls the last turn waits with ({@link ToolApproval}), which are then the last messages of
 * the history. The field {@code approvedToolCalls} makes it a decision: the ids of the approved calls, empty when all
 * are rejected.
 */
public interface PipelineAgent {

    Logger LOG = LoggerFactory.getLogger(PipelineAgent.class);

    String FIELD_APPROVED_TOOL_CALLS = "approvedToolCalls";

    String SYSTEM_PROMPT = "server/agents/prompts/pipeline-builder-system.md";

    String USER_PROMPT = """
            {{message}}
            {{config}}
        """;

    @SystemMessage(fromResource = SYSTEM_PROMPT)
    @UserMessage(USER_PROMPT)
    Result<String> chat(@V("message") String message, @V("config") String config);

    /** Runs the approved calls of the turn that waits at the end of the chat memory, and lets the model go on. */
    Result<String> resume(ToolApprovalResponse response);

    static String process(final ChatModel chatModel, final JsonObject body, final AgentInteractionLogger interactionLog) {
        final JsonArray historyJson = body.getAsJsonArray("history");
        final List<ChatMessage> history = AgentHistory.toMessages(historyJson);
        final List<ChatMessage> newMessages = body.has(FIELD_APPROVED_TOOL_CALLS)
                ? resume(chatModel, history, body, interactionLog)
                : chat(chatModel, history, body, interactionLog);
        return new Gson().toJson(AgentHistory.toJson(newMessages));
    }

    private static List<ChatMessage> chat(
            final ChatModel chatModel,
            final List<ChatMessage> history,
            final JsonObject body,
            final AgentInteractionLogger interactionLog) {

        final dev.langchain4j.data.message.UserMessage lastUserMessage = (dev.langchain4j.data.message.UserMessage) history.removeLast();
        final List<ChatMessage> messages = AgentHistory.answerOpenCalls(history, ToolApproval.SKIPPED);
        final ChatMemory memory = createMemory(messages);
        interactionLog.userMessage(lastUserMessage.singleText(), getCanvasConfig(body));

        final Result<String> result = createAgent(chatModel, memory, interactionLog)
                .chat(lastUserMessage.singleText(), createContext(body));
        return getNewMessages(result, memory, messages.size(), interactionLog);
    }

    /**
     * Goes on with the turn that waits for the user's approval. LangChain4j resumes from the chat memory alone, so
     * the memory must hold what the model saw when it made the calls: the system prompt and the context of the
     * user's message, which are not part of the history.
     */
    private static List<ChatMessage> resume(
            final ChatModel chatModel,
            final List<ChatMessage> history,
            final JsonObject body,
            final AgentInteractionLogger interactionLog) {

        final ChatMessage waitingTurn = history.removeLast();
        final ToolApprovalRequest request = AgentHistory.approvalRequest(waitingTurn)
                .map(ToolApprovalRequest::fromJson)
                .orElseThrow(() -> new IllegalArgumentException("No tool call of the conversation waits for approval"));
        final Set<String> approvedIds = new HashSet<>();
        for (final JsonElement id : body.getAsJsonArray(FIELD_APPROVED_TOOL_CALLS)) {
            approvedIds.add(id.getAsString());
        }
        if (!ToolApproval.claim(request)) {
            return createUnresumedAnswer(waitingTurn, ToolApproval.ANSWERED_BEFORE, ANSWERED_BEFORE_MESSAGE);
        }
        for (final PendingToolCall call : request.pendingToolCalls()) {
            interactionLog.toolApprovalDecision(call, ToolApproval.isApproved(call, approvedIds));
        }

        final List<ChatMessage> messages = new ArrayList<>();
        messages.add(createSystemMessage());
        messages.addAll(AgentHistory.answerOpenCalls(history, ToolApproval.SKIPPED));
        addContextToLastUserMessage(messages, createContext(body));
        messages.add(waitingTurn);
        final ChatMemory memory = createMemory(messages);
        try {
            final Result<String> result = createAgent(chatModel, memory, interactionLog)
                    .resume(ToolApproval.decide(request, approvedIds));
            return getNewMessages(result, memory, messages.size(), interactionLog);
        } catch (final RuntimeException e) {
            // Approved calls may have run (e.g. a job was launched and then the model could not be reached): their
            // results must reach the browser, or neither the user nor the model learns about them.
            LOG.error("Agent failed after the user decided about its tool calls", e);
            interactionLog.error(e);
            final String message = "An error occurred: " + e.getMessage() + "\n\n" + RESUME_FAILED_MESSAGE;
            final List<ChatMessage> newMessages = getMessagesFrom(memory, messages.size());
            if (newMessages.isEmpty()) {
                return createUnresumedAnswer(waitingTurn, ToolApproval.FAILED, message);
            }
            newMessages.add(createServerMessage(message));
            return newMessages;
        }
    }

    private static PipelineAgent createAgent(
            final ChatModel chatModel,
            final ChatMemory memory,
            final AgentInteractionLogger interactionLog) {

        return AiServices.builder(PipelineAgent.class)
                .chatModel(chatModel)
                .chatMemory(memory)
                .tools(
                        PipelineExecutor.create(),
                        DocsReader.create(),
                        CodeReader.create(),
                        JobTools.create(),
                        FeatureValidator.create(),
                        PipelineLauncher.create()
                )
                .toolCallPolicy(ToolApproval.POLICY)
                // a call the model wrote wrong arguments for is the model's to correct, not the end of the turn
                .toolArgumentsErrorHandler((error, context) -> ToolErrorHandlerResult.text("ERROR: " + error.getMessage()))
                // the default of LangChain4j, which is going to change
                .toolExecutionErrorHandler(ToolExecutionErrorHandler.sendExceptionMessageToLlm())
                .afterToolExecution(interactionLog::toolExecution)
                .build();
    }

    private static ChatMemory createMemory(final List<ChatMessage> messages) {
        final ChatMemory memory = MessageWindowChatMemory.withMaxMessages(messages.size() + 200);
        messages.forEach(memory::add);
        return memory;
    }

    private static List<ChatMessage> getMessagesFrom(final ChatMemory memory, final int start) {
        final List<ChatMessage> messages = memory.messages();
        return new ArrayList<>(messages.subList(start, messages.size()));
    }

    private static List<ChatMessage> getNewMessages(
            final Result<String> result,
            final ChatMemory memory,
            final int start,
            final AgentInteractionLogger interactionLog) {

        final List<ChatMessage> newMessages = getMessagesFrom(memory, start);
        for (final ChatMessage newMessage : newMessages) {
            if (newMessage instanceof AiMessage aiMessage
                    && aiMessage.text() != null && !aiMessage.text().isBlank()) {
                interactionLog.assistantMessage(aiMessage.text());
            }
        }

        if (result.toolApprovalRequest() != null) {
            // the turn ends with calls that wait for the user, not with an answer
            result.toolApprovalRequest().pendingToolCalls().forEach(interactionLog::toolApprovalRequest);
        } else if (!endsWithAnswer(newMessages)) {
            // e.g. Gemini's MALFORMED_RESPONSE for a history it cannot continue: tell the user
            // instead of returning nothing (the UI would silently show no reply)
            newMessages.add(createServerMessage(EMPTY_ANSWER_MESSAGE));
        }
        return newMessages;
    }

    String EMPTY_ANSWER_MESSAGE = "The model returned an empty answer. This can happen when a conversation "
            + "started with an earlier version or another model is continued. Please clear the conversation and try again.";

    String ANSWERED_BEFORE_MESSAGE = "This request for approval was answered before, maybe in another tab, "
            + "so nothing ran again. Check the outcome of the first answer before you ask for the same call again.";

    String RESUME_FAILED_MESSAGE = "The results above show which calls ran before the error; none of them runs again. "
            + "Send a message to go on.";

    /** Whether the new messages end with a model answer that has text. */
    static boolean endsWithAnswer(final List<ChatMessage> newResponseMessages) {
        return !newResponseMessages.isEmpty()
                && newResponseMessages.getLast() instanceof AiMessage aiMessage
                && aiMessage.text() != null && !aiMessage.text().isBlank();
    }

    /** The answer to a decision that ran nothing: the {@code result} for each call that waited, and a message. */
    private static List<ChatMessage> createUnresumedAnswer(
            final ChatMessage waitingTurn, final String result, final String message) {

        final List<ChatMessage> turn = AgentHistory.answerOpenCalls(List.of(waitingTurn), result);
        final List<ChatMessage> newMessages = new ArrayList<>(turn.subList(1, turn.size()));
        newMessages.add(createServerMessage(message));
        return newMessages;
    }

    /** A message of the server itself, in the JSON shape the model answers in. */
    private static AiMessage createServerMessage(final String message) {
        return AiMessage.from(new Gson().toJson(Map.of("message", message)));
    }

    private static dev.langchain4j.data.message.SystemMessage createSystemMessage() {
        try (final InputStream is = PipelineAgent.class.getResourceAsStream("/" + SYSTEM_PROMPT)) {
            final String template = new String(
                    Objects.requireNonNull(is, SYSTEM_PROMPT).readAllBytes(), StandardCharsets.UTF_8);
            return render(template, Map.of()).toSystemMessage();
        } catch (final IOException e) {
            throw new UncheckedIOException("Failed to read " + SYSTEM_PROMPT, e);
        }
    }

    private static void addContextToLastUserMessage(final List<ChatMessage> messages, final String context) {
        for (int i = messages.size() - 1; i >= 0; i--) {
            if (messages.get(i) instanceof dev.langchain4j.data.message.UserMessage userMessage) {
                messages.set(i, render(USER_PROMPT, Map.of("message", userMessage.singleText(), "config", context))
                        .toUserMessage());
                return;
            }
        }
    }

    /** Renders a prompt the way {@link #chat} does. */
    private static Prompt render(final String template, final Map<String, Object> variables) {
        return PromptTemplate.from(template).apply(variables);
    }

    private static String createContext(final JsonObject body) {
        return createCanvasConfigContext(getCanvasConfig(body)) + createSelectionContext(body);
    }

    private static String getCanvasConfig(final JsonObject body) {
        if (!body.has("config") || !body.get("config").isJsonPrimitive()) {
            return "";
        }
        return body.get("config").getAsString().trim();
    }

    private static String createCanvasConfigContext(final String canvasConfig) {
        if (canvasConfig.isEmpty()) {
            return "";
        }
        return "\nCurrent pipeline config on the user's canvas:\n```yaml\n" + canvasConfig + "\n```";
    }

    /**
     * The module the user has selected in the builder (canvas node / editor cursor),
     * sent by the UI as {@code selection}; lets "fix this module" style requests resolve.
     */
    private static String createSelectionContext(final JsonObject body) {
        if (!body.has("selection") || !body.get("selection").isJsonPrimitive()) {
            return "";
        }
        final String selection = body.get("selection").getAsString().trim();
        if (selection.isEmpty()) {
            return "";
        }
        return "\nThe user currently has the module `" + selection + "` selected in the builder; "
                + "\"this module\" refers to it.";
    }

}
