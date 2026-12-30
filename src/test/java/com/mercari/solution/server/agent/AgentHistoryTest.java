package com.mercari.solution.server.agent;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import dev.langchain4j.agent.tool.ToolExecutionRequest;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.ToolExecutionResultMessage;
import dev.langchain4j.data.message.UserMessage;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

public class AgentHistoryTest {

    private static final String SIGNATURE = AgentHistory.ATTRIBUTE_SIGNATURE;
    private static final String SIGNATURE_PREFIX = AgentHistory.ATTRIBUTE_SIGNATURE_PREFIX;

    private static ToolExecutionRequest request(final String id, final String name, final String arguments) {
        return ToolExecutionRequest.builder().id(id).name(name).arguments(arguments).build();
    }

    private static JsonArray toJson(final List<ChatMessage> messages) {
        return JsonParser.parseString(new Gson().toJson(AgentHistory.toJson(messages))).getAsJsonArray();
    }

    @Test
    public void testToolCallingTurnRoundTrips() {
        final ToolExecutionRequest first = request("call_1", "readDocs", "{\"module\":\"source/create\"}");
        final ToolExecutionRequest second = request("call_2", "readDocs", "{\"module\":\"sink/debug\"}");
        final List<ChatMessage> produced = List.of(
                AiMessage.builder()
                        .text("Reading both docs.")
                        .toolExecutionRequests(List.of(first, second))
                        .attributes(Map.of(SIGNATURE, "c2lnLXRleHQ=", SIGNATURE_PREFIX + "call_1", "c2lnLTE="))
                        .build(),
                ToolExecutionResultMessage.from(first, "create docs"),
                ToolExecutionResultMessage.from(second, "debug docs"),
                AiMessage.builder().text("{\"message\": \"done\"}").attributes(Map.of(SIGNATURE, "c2lnLWZpbmFs")).build());

        final JsonArray json = toJson(produced);
        // flat for the UI: text, one message per tool call, the results, the final text
        Assertions.assertEquals(6, json.size());
        final JsonObject text = json.get(0).getAsJsonObject();
        final JsonObject call1 = json.get(1).getAsJsonObject();
        final JsonObject call2 = json.get(2).getAsJsonObject();
        Assertions.assertEquals("Reading both docs.", text.get("content").getAsString());
        Assertions.assertEquals("call_1", call1.getAsJsonObject("toolCall").get("id").getAsString());
        // each part of the tool-calling turn carries its own signature
        Assertions.assertEquals("c2lnLXRleHQ=", text.get(AgentHistory.FIELD_SIGNATURE).getAsString());
        Assertions.assertEquals("c2lnLTE=", call1.get(AgentHistory.FIELD_SIGNATURE).getAsString());
        Assertions.assertFalse(call2.has(AgentHistory.FIELD_SIGNATURE));
        Assertions.assertEquals("tool", json.get(3).getAsJsonObject().get("role").getAsString());
        // the final answer is plain text for the UI
        Assertions.assertFalse(json.get(5).getAsJsonObject().has(AgentHistory.FIELD_SIGNATURE));

        final JsonArray history = new JsonArray();
        final JsonObject user = new JsonObject();
        user.addProperty("role", "user");
        user.addProperty("content", "build it");
        history.add(user);
        history.addAll(json);

        final List<ChatMessage> restored = AgentHistory.toMessages(history);
        Assertions.assertEquals(5, restored.size());
        Assertions.assertEquals("build it", ((UserMessage) restored.get(0)).singleText());
        final AiMessage turn = (AiMessage) restored.get(1);
        Assertions.assertEquals("Reading both docs.", turn.text());
        Assertions.assertEquals(List.of(first, second), turn.toolExecutionRequests());
        Assertions.assertEquals("c2lnLXRleHQ=", turn.attribute(SIGNATURE, String.class));
        Assertions.assertEquals("c2lnLTE=", turn.attribute(SIGNATURE_PREFIX + "call_1", String.class));
        Assertions.assertNull(turn.attribute(SIGNATURE_PREFIX + "call_2", String.class));
        Assertions.assertEquals("call_1", ((ToolExecutionResultMessage) restored.get(2)).id());
        Assertions.assertEquals("debug docs", ((ToolExecutionResultMessage) restored.get(3)).text());
        final AiMessage answer = (AiMessage) restored.get(4);
        Assertions.assertEquals("{\"message\": \"done\"}", answer.text());
        Assertions.assertFalse(answer.hasToolExecutionRequests());
    }

    @Test
    public void testConsecutiveToolRoundsStaySeparateTurns() {
        final ToolExecutionRequest first = request("call_1", "readDocs", "{}");
        final ToolExecutionRequest second = request("call_2", "runPipeline", "{}");
        final JsonArray json = toJson(List.of(
                AiMessage.builder().toolExecutionRequests(List.of(first))
                        .attributes(Map.of(SIGNATURE_PREFIX + "call_1", "c2lnLTE=")).build(),
                ToolExecutionResultMessage.from(first, "docs"),
                AiMessage.builder().toolExecutionRequests(List.of(second))
                        .attributes(Map.of(SIGNATURE_PREFIX + "call_2", "c2lnLTI=")).build(),
                ToolExecutionResultMessage.from(second, "ok")));

        final List<ChatMessage> restored = AgentHistory.toMessages(json);
        Assertions.assertEquals(4, restored.size());
        Assertions.assertEquals(List.of(first), ((AiMessage) restored.get(0)).toolExecutionRequests());
        Assertions.assertEquals("c2lnLTE=", ((AiMessage) restored.get(0)).attribute(SIGNATURE_PREFIX + "call_1", String.class));
        Assertions.assertEquals(List.of(second), ((AiMessage) restored.get(2)).toolExecutionRequests());
        Assertions.assertEquals("c2lnLTI=", ((AiMessage) restored.get(2)).attribute(SIGNATURE_PREFIX + "call_2", String.class));
    }

    @Test
    public void testTurnWithoutSignature() {
        final ToolExecutionRequest only = request("call_1", "readDocs", "{}");
        final JsonArray json = toJson(List.of(AiMessage.builder().toolExecutionRequests(List.of(only)).build()));
        Assertions.assertFalse(json.get(0).getAsJsonObject().has(AgentHistory.FIELD_SIGNATURE));

        final AiMessage restored = (AiMessage) AgentHistory.toMessages(json).get(0);
        Assertions.assertEquals(List.of(only), restored.toolExecutionRequests());
        Assertions.assertNull(restored.attribute(SIGNATURE_PREFIX + "call_1", String.class));
    }

    @Test
    public void testHistoryWithoutSignaturesGroupsParallelCalls() {
        // a conversation the browser kept from before thoughtSignature existed: adjacent assistant
        // tool calls are still one model turn
        final JsonArray history = JsonParser.parseString("""
                [
                  {"role": "user", "content": "build it"},
                  {"role": "assistant", "content": "", "toolCall": {"id": "a", "name": "readDocs", "arguments": "{}"}},
                  {"role": "assistant", "content": "", "toolCall": {"id": "b", "name": "readDocs", "arguments": "{}"}},
                  {"role": "tool", "content": "docs a", "toolCall": {"id": "a", "name": "readDocs", "arguments": ""}},
                  {"role": "tool", "content": "docs b"},
                  {"role": "assistant", "content": "done"},
                  {"role": "user", "content": "thanks"}
                ]
                """).getAsJsonArray();
        final List<ChatMessage> restored = AgentHistory.toMessages(history);
        Assertions.assertEquals(6, restored.size());
        final AiMessage turn = (AiMessage) restored.get(1);
        Assertions.assertNull(turn.text());
        Assertions.assertEquals(2, turn.toolExecutionRequests().size());
        Assertions.assertEquals("b", turn.toolExecutionRequests().get(1).id());
        Assertions.assertEquals("a", ((ToolExecutionResultMessage) restored.get(2)).id());
        Assertions.assertEquals("unknown", ((ToolExecutionResultMessage) restored.get(3)).toolName());
        Assertions.assertEquals("done", ((AiMessage) restored.get(4)).text());
        Assertions.assertEquals("thanks", ((UserMessage) restored.get(5)).singleText());
    }

    /** The request for the user's approval must come back from the browser as it was written. */
    @Test
    public void testWaitingTurnRoundTrips() {
        final ToolExecutionRequest first = request("call_1", "runPipeline", "{\"dryRun\":true}");
        final ToolExecutionRequest second = request("call_2", "launchPipeline", "{\"config\":\"a: '<b>' & \\\"c\\\"\"}");
        final String approvalRequest = "{\"version\":1,\"toolCalls\":[{\"arguments\":\"a: '<b>' = \\\"c\\\"\"}]}";
        final AiMessage waiting = AiMessage.builder()
                .text("Launching.")
                .toolExecutionRequests(List.of(first, second))
                .attributes(Map.of(
                        SIGNATURE_PREFIX + "call_1", "c2lnLTE=",
                        AgentHistory.ATTRIBUTE_APPROVAL_REQUEST, approvalRequest))
                .build();

        final JsonArray json = toJson(List.of(waiting));
        Assertions.assertEquals(3, json.size());
        // on the first tool call of the turn only
        Assertions.assertFalse(json.get(0).getAsJsonObject().has(AgentHistory.FIELD_APPROVAL_REQUEST));
        Assertions.assertEquals(approvalRequest, json.get(1).getAsJsonObject().get(AgentHistory.FIELD_APPROVAL_REQUEST).getAsString());
        Assertions.assertFalse(json.get(2).getAsJsonObject().has(AgentHistory.FIELD_APPROVAL_REQUEST));

        final List<ChatMessage> restored = AgentHistory.toMessages(json);
        Assertions.assertEquals(List.of(waiting), restored);
        Assertions.assertEquals(approvalRequest, AgentHistory.approvalRequest(restored.getFirst()).orElseThrow());

        Assertions.assertTrue(AgentHistory.approvalRequest(AiMessage.from("done")).isEmpty());
        Assertions.assertTrue(AgentHistory.approvalRequest(AiMessage.from(first)).isEmpty());
        Assertions.assertTrue(AgentHistory.approvalRequest(UserMessage.from("hi")).isEmpty());
    }

    @Test
    public void testAnswerOpenCalls() {
        final ToolExecutionRequest first = request("call_1", "readDocs", "{}");
        final ToolExecutionRequest second = request("call_2", "launchPipeline", "{}");
        final ToolExecutionRequest third = request("call_3", "runPipeline", "{}");
        final ToolExecutionRequest fourth = request("call_4", "launchPipeline", "{}");
        final List<ChatMessage> messages = List.of(
                UserMessage.from("launch it"),
                AiMessage.from(first),
                ToolExecutionResultMessage.from(first, "docs"),
                AiMessage.from(List.of(second, third)),
                UserMessage.from("wait"),
                AiMessage.from("done"),
                AiMessage.from(fourth));

        final List<ChatMessage> answered = AgentHistory.answerOpenCalls(messages, "NOT RUN");
        Assertions.assertEquals(List.of(
                messages.get(0),
                messages.get(1),
                messages.get(2),
                messages.get(3),
                ToolExecutionResultMessage.from(second, "NOT RUN"),
                ToolExecutionResultMessage.from(third, "NOT RUN"),
                messages.get(4),
                messages.get(5),
                messages.get(6),
                ToolExecutionResultMessage.from(fourth, "NOT RUN")), answered);
        // nothing is open any more
        Assertions.assertEquals(answered, AgentHistory.answerOpenCalls(answered, "other"));
    }

    @Test
    public void testUnknownRoleIsSkipped() {
        final JsonArray history = JsonParser.parseString("""
                [
                  {"role": "system", "content": "ignored"},
                  {"role": "user", "content": "build it"}
                ]
                """).getAsJsonArray();
        final List<ChatMessage> restored = AgentHistory.toMessages(history);
        Assertions.assertEquals(1, restored.size());
        Assertions.assertEquals("build it", ((UserMessage) restored.get(0)).singleText());
    }

}
