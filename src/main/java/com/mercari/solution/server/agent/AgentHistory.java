package com.mercari.solution.server.agent;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import dev.langchain4j.agent.tool.ToolExecutionRequest;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.ToolExecutionResultMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.service.tool.policy.ToolApprovalMarker;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Converts the agent conversation between LangChain4j messages and the JSON messages the UI keeps
 * and sends back as {@code history} on the next request.
 *
 * <p>JSON messages are flat — one message per tool call:
 * <pre>
 * {"role": "user",      "content": "..."}
 * {"role": "assistant", "content": "..."}                                    // text
 * {"role": "assistant", "content": "", "toolCall": {id, name, arguments}}    // one tool call
 * {"role": "tool",      "content": "...", "toolCall": {id, name, arguments: ""}}
 * </pre>
 *
 * <p>A model turn is restored as the model produced it, which Gemini 4 requires of a turn that
 * called tools (it answers a history replayed without that with an empty MALFORMED_RESPONSE):
 * <ul>
 *   <li>Adjacent assistant messages are one model turn — its text and its (parallel) tool calls —
 *       and are put back into a single {@code AiMessage}. In the flat history two model turns are
 *       always separated by tool results or a user message.</li>
 *   <li>{@code thoughtSignature} — the opaque signature Gemini attaches to a part of a tool-calling
 *       turn (base64), stored on the JSON message of that part and handed back to the model on
 *       replay. Optional: older conversations kept by the browser do not have it.</li>
 * </ul>
 *
 * <p>A turn whose calls wait for the user's approval ({@link ToolApproval}) carries {@code toolApprovalRequest} on its
 * first tool call: the request as LangChain4j wrote it, a JSON text. The UI shows the calls from this text, because
 * the approved calls run with the arguments in it.
 *
 * <p>The UI stores and returns the messages untouched, except that it drops {@code toolApprovalRequest} from a turn
 * once the user decided.
 */
final class AgentHistory {

    static final String FIELD_SIGNATURE = "thoughtSignature";
    static final String FIELD_APPROVAL_REQUEST = "toolApprovalRequest";

    /**
     * AiMessage attributes under which langchain4j-google-genai keeps thought signatures: the plain
     * key for the text part, the prefix + tool call id for a function call part.
     */
    static final String ATTRIBUTE_SIGNATURE = "thought_signature";
    static final String ATTRIBUTE_SIGNATURE_PREFIX = "thought_signature_";

    /** AiMessage attribute by which langchain4j finds the turn to resume in the chat memory. */
    static final String ATTRIBUTE_APPROVAL_REQUEST = ToolApprovalMarker.ATTRIBUTE;

    private AgentHistory() {
    }

    static List<ChatMessage> toMessages(final JsonArray historyJson) {
        final List<ChatMessage> messages = new ArrayList<>();
        for (int i = 0; i < historyJson.size(); i++) {
            final JsonObject msg = historyJson.get(i).getAsJsonObject();
            final String role = msg.get("role").getAsString();
            final String content = getString(msg, "content").orElse("");

            switch (role) {
                case "user" -> messages.add(UserMessage.from(content));
                case "assistant" -> {
                    // the following assistant messages belong to the same model turn
                    int end = i;
                    while (end + 1 < historyJson.size() && isAssistant(historyJson.get(end + 1).getAsJsonObject())) {
                        end++;
                    }
                    messages.add(toAiMessage(historyJson, i, end));
                    i = end;
                }
                case "tool" -> {
                    // a result without toolCall still becomes a tool result, of a dummy request
                    final JsonObject toolCall = hasToolCall(msg) ? msg.getAsJsonObject("toolCall") : new JsonObject();
                    final ToolExecutionRequest request = ToolExecutionRequest.builder()
                            .id(getString(toolCall, "id").orElseGet(() -> UUID.randomUUID().toString()))
                            .name(getString(toolCall, "name").orElse("unknown"))
                            .arguments("")
                            .build();
                    messages.add(ToolExecutionResultMessage.from(request, content));
                }
                // a message of any other role is not part of the conversation: a null entry would
                // fail later, in the chat memory or the model request
                default -> {}
            }
        }
        return messages;
    }

    private static AiMessage toAiMessage(final JsonArray historyJson, final int from, final int to) {
        final StringBuilder text = new StringBuilder();
        final List<ToolExecutionRequest> requests = new ArrayList<>();
        final Map<String, Object> attributes = new LinkedHashMap<>();
        for (int i = from; i <= to; i++) {
            final JsonObject msg = historyJson.get(i).getAsJsonObject();
            final Optional<String> signature = getString(msg, FIELD_SIGNATURE).filter(s -> !s.isEmpty());
            if (hasToolCall(msg)) {
                final ToolExecutionRequest request = toToolRequest(msg.getAsJsonObject("toolCall"));
                requests.add(request);
                signature.ifPresent(s -> attributes.put(ATTRIBUTE_SIGNATURE_PREFIX + request.id(), s));
                getString(msg, FIELD_APPROVAL_REQUEST).ifPresent(s -> attributes.put(ATTRIBUTE_APPROVAL_REQUEST, s));
            } else {
                text.append(getString(msg, "content").orElse(""));
                signature.ifPresent(s -> attributes.put(ATTRIBUTE_SIGNATURE, s));
            }
        }
        if (requests.isEmpty() && attributes.isEmpty()) {
            return AiMessage.from(text.toString());
        }
        final AiMessage.Builder builder = AiMessage.builder();
        if (!text.isEmpty()) {
            builder.text(text.toString());
        }
        if (!requests.isEmpty()) {
            builder.toolExecutionRequests(requests);
        }
        if (!attributes.isEmpty()) {
            builder.attributes(attributes);
        }
        return builder.build();
    }

    static List<Map<String, Object>> toJson(final List<ChatMessage> messages) {
        final List<Map<String, Object>> json = new ArrayList<>();
        for (final ChatMessage message : messages) {
            switch (message) {
                case AiMessage aiMessage -> {
                    final boolean hasTools = aiMessage.hasToolExecutionRequests();
                    final String text = aiMessage.text();
                    if (text != null && !text.isBlank()) {
                        final Map<String, Object> textMessage = new LinkedHashMap<>();
                        textMessage.put("role", "assistant");
                        textMessage.put("content", text);
                        if (hasTools) {
                            // only a tool-calling turn is replayed part by part
                            putSignature(textMessage, aiMessage, ATTRIBUTE_SIGNATURE);
                        }
                        json.add(textMessage);
                    }
                    if (hasTools) {
                        String approvalRequest = approvalRequest(aiMessage).orElse(null);
                        for (final ToolExecutionRequest toolRequest : aiMessage.toolExecutionRequests()) {
                            final Map<String, Object> toolCallMessage = new LinkedHashMap<>();
                            toolCallMessage.put("role", "assistant");
                            toolCallMessage.put("content", "");
                            toolCallMessage.put("toolCall", Map.of(
                                    "id", Optional.ofNullable(toolRequest.id()).orElse(""),
                                    "name", toolRequest.name(),
                                    "arguments", Optional.ofNullable(toolRequest.arguments()).orElse("")
                            ));
                            if (toolRequest.id() != null) {
                                putSignature(toolCallMessage, aiMessage, ATTRIBUTE_SIGNATURE_PREFIX + toolRequest.id());
                            }
                            if (approvalRequest != null) {
                                toolCallMessage.put(FIELD_APPROVAL_REQUEST, approvalRequest);
                                approvalRequest = null; // once per turn
                            }
                            json.add(toolCallMessage);
                        }
                    }
                }
                case ToolExecutionResultMessage toolResultMessage -> {
                    final Map<String, Object> toolResultMessageJson = new LinkedHashMap<>();
                    toolResultMessageJson.put("role", "tool");
                    toolResultMessageJson.put("content", toolResultMessage.text());
                    toolResultMessageJson.put("toolCall", Map.of(
                            "id", Optional.ofNullable(toolResultMessage.id()).orElse(""),
                            "name", toolResultMessage.toolName(),
                            "arguments", "" // the result message does not keep the arguments
                    ));
                    json.add(toolResultMessageJson);
                }
                default -> {}
            }
        }
        return json;
    }

    /** The request a turn waits on for the user's approval, as LangChain4j wrote it; empty for any other message. */
    static Optional<String> approvalRequest(final ChatMessage message) {
        return message instanceof AiMessage aiMessage && aiMessage.hasToolExecutionRequests()
                ? Optional.ofNullable(aiMessage.attribute(ATTRIBUTE_APPROVAL_REQUEST, String.class))
                : Optional.empty();
    }

    /**
     * Gives every turn whose tool calls have no results the {@code result} for each of its calls. The calls of a turn
     * that waited for approval have none when the conversation went on without a decision, and the model API refuses a
     * call without a result.
     */
    static List<ChatMessage> answerOpenCalls(final List<ChatMessage> messages, final String result) {
        final List<ChatMessage> answered = new ArrayList<>();
        for (int i = 0; i < messages.size(); i++) {
            answered.add(messages.get(i));
            final boolean hasResults = i + 1 < messages.size()
                    && messages.get(i + 1) instanceof ToolExecutionResultMessage;
            if (messages.get(i) instanceof AiMessage aiMessage && !hasResults) {
                for (final ToolExecutionRequest request : aiMessage.toolExecutionRequests()) {
                    answered.add(ToolExecutionResultMessage.from(request, result));
                }
            }
        }
        return answered;
    }

    private static void putSignature(final Map<String, Object> jsonMessage, final AiMessage aiMessage, final String attribute) {
        final String signature = aiMessage.attribute(attribute, String.class);
        if (signature != null && !signature.isEmpty()) {
            jsonMessage.put(FIELD_SIGNATURE, signature);
        }
    }

    private static ToolExecutionRequest toToolRequest(final JsonObject toolCall) {
        return ToolExecutionRequest.builder()
                .id(getString(toolCall, "id").filter(s -> !s.isEmpty()).orElseGet(() -> UUID.randomUUID().toString()))
                .name(toolCall.get("name").getAsString())
                .arguments(getString(toolCall, "arguments").orElse(""))
                .build();
    }

    private static boolean isAssistant(final JsonObject msg) {
        return "assistant".equals(getString(msg, "role").orElse(null));
    }

    private static boolean hasToolCall(final JsonObject msg) {
        return msg.has("toolCall") && msg.get("toolCall").isJsonObject();
    }

    private static Optional<String> getString(final JsonObject object, final String field) {
        if (!object.has(field) || !object.get(field).isJsonPrimitive()) {
            return Optional.empty();
        }
        return Optional.of(object.get(field).getAsString());
    }

}
