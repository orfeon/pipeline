package com.mercari.solution.server.agent;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.mercari.solution.server.mcp.tool.Tool;
import com.mercari.solution.util.pipeline.AssemblyEffects;
import dev.langchain4j.agent.tool.ToolExecutionRequest;
import dev.langchain4j.agent.tool.ToolSpecification;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.SystemMessage;
import dev.langchain4j.data.message.ToolExecutionResultMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.json.JsonBooleanSchema;
import dev.langchain4j.service.tool.ToolExecution;
import dev.langchain4j.service.tool.policy.PendingToolCall;
import dev.langchain4j.test.mock.MockChatModel;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public class PipelineAgentTest {

    private static final String CONFIG = """
            sources:
              - name: input
                module: create
                parameters:
                  type: element
                  schema: {fields: [{name: id, type: string}]}
                  elements: [{id: row1}]
            sinks:
              - name: out
                module: debug
                inputs: [input]
            """;

    private static final Map<String, Object> DRY_RUN = Map.of("config", CONFIG, "dryRun", true);
    private static final Map<String, Object> RUN = Map.of("config", CONFIG, "dryRun", false);
    /** Fails before it reaches a cloud service, should it ever run by mistake. */
    private static final Map<String, Object> LAUNCH = Map.of("config", CONFIG, "runner", "noSuchRunner");

    /** What the browser does: it keeps the conversation and sends all of it with every request. */
    private static class Conversation {

        private final JsonArray history = new JsonArray();
        private final List<String> events = new ArrayList<>();
        private String canvas = "canvas: before";

        /** The user writes a message. Returns the messages of the answer. */
        private JsonArray say(final ChatModel model, final String message) {
            final JsonObject user = new JsonObject();
            user.addProperty("role", "user");
            user.addProperty("content", message);
            history.add(user);
            final JsonArray answer = request(model, createBody());
            history.addAll(answer);
            return answer;
        }

        /** The user approves the calls with these ids and rejects the others. */
        private JsonArray decide(final ChatModel model, final String... approvedIds) {
            final JsonObject body = createBody();
            body.add(PipelineAgent.FIELD_APPROVED_TOOL_CALLS, new Gson().toJsonTree(approvedIds));
            final JsonArray answer = request(model, body);
            for (final JsonElement message : history) {
                message.getAsJsonObject().remove(AgentHistory.FIELD_APPROVAL_REQUEST);
            }
            history.addAll(answer);
            return answer;
        }

        private JsonObject createBody() {
            final JsonObject body = new JsonObject();
            body.add("history", history.deepCopy());
            body.addProperty("config", canvas);
            body.addProperty("selection", "input");
            return body;
        }

        private JsonArray request(final ChatModel model, final JsonObject body) {
            final AgentInteractionLogger log = new AgentInteractionLogger("test", "mock", history.size()) {
                @Override
                public void toolExecution(final ToolExecution execution) {
                    super.toolExecution(execution);
                    events.add("executed " + execution.request().id());
                }

                @Override
                public void toolApprovalRequest(final PendingToolCall call) {
                    super.toolApprovalRequest(call);
                    events.add("waits " + call.toolExecutionRequest().id());
                }

                @Override
                public void toolApprovalDecision(final PendingToolCall call, final boolean approved) {
                    super.toolApprovalDecision(call, approved);
                    events.add((approved ? "approved " : "rejected ") + call.toolExecutionRequest().id());
                }

                @Override
                public void error(final Throwable e) {
                    super.error(e);
                    events.add("error " + e.getMessage());
                }
            };
            return JsonParser.parseString(PipelineAgent.process(model, body, log)).getAsJsonArray();
        }
    }

    private static JsonObject last(final JsonArray messages) {
        return messages.get(messages.size() - 1).getAsJsonObject();
    }

    /** The text of the assistant message at the end of an answer: the model's, or {@code message} of the server's. */
    private static String lastText(final JsonArray messages) {
        final JsonObject last = last(messages);
        Assertions.assertEquals("assistant", last.get("role").getAsString(), messages::toString);
        Assertions.assertFalse(last.has("toolCall"), messages::toString);
        final String content = last.get("content").getAsString();
        return content.startsWith("{")
                ? JsonParser.parseString(content).getAsJsonObject().get("message").getAsString()
                : content;
    }

    /** The result an answer holds for the call with this id. */
    private static String resultOf(final JsonArray messages, final String id) {
        final List<String> results = new ArrayList<>();
        for (final JsonElement element : messages) {
            final JsonObject message = element.getAsJsonObject();
            if ("tool".equals(message.get("role").getAsString())
                    && id.equals(message.getAsJsonObject("toolCall").get("id").getAsString())) {
                results.add(message.get("content").getAsString());
            }
        }
        Assertions.assertEquals(1, results.size(), () -> "results of " + id + " in " + messages);
        return results.getFirst();
    }

    /** The calls an answer asks the user to approve, as the UI reads them; empty when it asks for none. */
    private static List<JsonObject> waitingCalls(final JsonArray messages) {
        final List<JsonObject> calls = new ArrayList<>();
        for (final JsonElement element : messages) {
            if (element.getAsJsonObject().has("toolApprovalRequest")) {
                final String request = element.getAsJsonObject().get("toolApprovalRequest").getAsString();
                for (final JsonElement call : JsonParser.parseString(request).getAsJsonObject().getAsJsonArray("toolCalls")) {
                    if ("APPROVAL_REQUIRED".equals(call.getAsJsonObject().get("status").getAsString())) {
                        calls.add(call.getAsJsonObject());
                    }
                }
            }
        }
        return calls;
    }

    private static <T> List<T> only(final Class<T> type, final List<ChatMessage> messages) {
        return messages.stream().filter(type::isInstance).map(type::cast).toList();
    }

    @Test
    public void testEndsWithAnswer() {
        final ToolExecutionRequest request = ToolExecutionRequest.builder().id("a").name("readDocs").arguments("{}").build();
        final AiMessage toolCall = AiMessage.from(request);
        final ToolExecutionResultMessage toolResult = ToolExecutionResultMessage.from(request, "docs");

        Assertions.assertTrue(PipelineAgent.endsWithAnswer(List.of(AiMessage.from("done"))));
        Assertions.assertTrue(PipelineAgent.endsWithAnswer(List.of(toolCall, toolResult, AiMessage.from("done"))));

        // nothing came back at all
        Assertions.assertFalse(PipelineAgent.endsWithAnswer(List.of()));
        // the model answered with an empty candidate (e.g. MALFORMED_RESPONSE)
        Assertions.assertFalse(PipelineAgent.endsWithAnswer(List.of(AiMessage.builder().build())));
        Assertions.assertFalse(PipelineAgent.endsWithAnswer(List.of(toolCall, toolResult, AiMessage.from(" "))));
        Assertions.assertFalse(PipelineAgent.endsWithAnswer(List.of(toolCall, toolResult)));
    }

    @Test
    public void testAnswer() {
        final Conversation conversation = new Conversation();
        final JsonArray answer = conversation.say(MockChatModel.thatResponds("Hello."), "hi");
        Assertions.assertEquals(1, answer.size(), answer::toString);
        Assertions.assertEquals("Hello.", lastText(answer));

        final JsonArray empty = conversation.say(MockChatModel.thatResponds(AiMessage.builder().build()), "and now?");
        Assertions.assertEquals(PipelineAgent.EMPTY_ANSWER_MESSAGE, lastText(empty));
    }

    @Test
    public void testDryRunNeedsNoApproval() {
        final Conversation conversation = new Conversation();
        final JsonArray answer = conversation.say(
                MockChatModel.thatCallsTool("runPipeline", DRY_RUN).thenResponds("It is valid."), "check it");
        Assertions.assertEquals(List.of(), waitingCalls(answer));
        Assertions.assertTrue(resultOf(answer, "tool_call_1").startsWith("SUCCESS: "), answer::toString);
        Assertions.assertEquals("It is valid.", lastText(answer));
        Assertions.assertEquals(List.of("executed tool_call_1"), conversation.events);
    }

    /** A run counts as dry only when the arguments say so beyond doubt, and nobody can judge an unclear one. */
    @Test
    public void testUnclearRunGoesBackToTheModel() {
        for (final String arguments : List.of(
                new Gson().toJson(Map.of("config", CONFIG)),
                new Gson().toJson(Map.of("config", CONFIG, "dryRun", "true")),
                new Gson().toJson(Map.of("config", CONFIG, "dryRun", 1)),
                new Gson().toJson(Map.of("config", CONFIG, "dryrun", true)),
                "{\"config\": \"\", \"dryRun\": null}",
                "[true]",
                "not json",
                "")) {
            final Conversation conversation = new Conversation();
            final JsonArray answer = conversation.say(
                    MockChatModel.thatCallsTool("runPipeline", arguments).thenResponds("I correct it."), "check it");
            Assertions.assertEquals(ToolApproval.UNCLEAR_RUN, resultOf(answer, "tool_call_1"), arguments);
            Assertions.assertEquals("I correct it.", lastText(answer));
            Assertions.assertEquals(List.of(), waitingCalls(answer), arguments);
            Assertions.assertEquals(List.of(), conversation.events, arguments);
        }
    }

    /** Nobody approves a dry run, so it may only read: this config would be taken off the subscription. */
    @Test
    public void testDryRunOnlyReads() {
        final JsonArray answer = new Conversation().say(MockChatModel
                .thatCallsTool("runPipeline", Map.of("config", "projects/myproject/subscriptions/configs", "dryRun", true))
                .thenResponds("Use the Dry Run button."), "check it");
        Assertions.assertEquals(List.of(), waitingCalls(answer));
        final String result = resultOf(answer, "tool_call_1");
        Assertions.assertTrue(result.startsWith("ERROR") && result.contains(AssemblyEffects.REFUSED), result);
        Assertions.assertEquals("Use the Dry Run button.", lastText(answer));
    }

    /** The user must learn that the builder shows the place of the config, not the config. */
    @Test
    public void testReasonNamesReference() {
        for (final String config : List.of(
                "gs://bucket/config.yaml", "ar://bucket/config", "data:c291cmNlczogW10=",
                "projects/p/locations/global/parameters/c/versions/1", "projects/p/subscriptions/s", "pom.xml", CONFIG, "")) {
            final JsonArray answer = new Conversation().say(MockChatModel.thatCallsTool("launchPipeline",
                    Map.of("config", config, "runner", "noSuchRunner")), "launch it");
            final String reason = waitingCalls(answer).getFirst().get("approvalRequiredReason").getAsString();
            Assertions.assertEquals(!config.equals(CONFIG) && !config.isEmpty(), reason.endsWith(ToolApproval.REFERENCE), config);
        }
    }

    /** Every tool that does more than read must wait for the user, also one that is added to the agent later. */
    @Test
    public void testToolsThatActNeedApproval() {
        final MockChatModel model = MockChatModel.thatResponds("Hello.");
        new Conversation().say(model, "hi");

        final List<String> acting = new ArrayList<>();
        for (final ToolSpecification specification : model.lastRequest().toolSpecifications()) {
            // an agent tool has the name of the MCP tool it wraps, in camel case
            final String mcpName = specification.name().replaceAll("([A-Z])", "-$1").toLowerCase(Locale.ROOT);
            if (Tool.find(mcpName).getClass().getAnnotation(Tool.Module.class).readOnly()) {
                continue;
            }
            acting.add(specification.name());
            final Map<String, Object> arguments = new HashMap<>();
            for (final String name : specification.parameters().required()) {
                final boolean flag = specification.parameters().properties().get(name) instanceof JsonBooleanSchema;
                arguments.put(name, flag ? false : "x");
            }
            final JsonArray answer = new Conversation().say(MockChatModel.thatCallsTool(specification.name(), arguments), "do it");
            Assertions.assertEquals(1, waitingCalls(answer).size(), () -> specification.name() + " -> " + answer);
        }
        Assertions.assertTrue(acting.containsAll(List.of("runPipeline", "launchPipeline")), acting::toString);
    }

    @Test
    public void testWrongArgumentsGoBackToTheModel() {
        final Conversation conversation = new Conversation();
        final JsonArray answer = conversation.say(MockChatModel
                .thatCallsTool("listModules", Map.of("type", "noSuchType"))
                .thenResponds("I correct it."), "what is there?");
        Assertions.assertTrue(resultOf(answer, "tool_call_1").startsWith("ERROR: "), answer::toString);
        Assertions.assertEquals("I correct it.", lastText(answer));
    }

    @Test
    public void testApprovedCallRuns() {
        final MockChatModel model = MockChatModel
                .thatResponds("Hello.")
                .thenCallsTool("runPipeline", DRY_RUN)
                .thenResponds(AiMessage.from("I will run it.", List.of(MockChatModel.toolCall("runPipeline", RUN))))
                .thenResponds("It ran.");
        final Conversation conversation = new Conversation();
        conversation.say(model, "hi");
        final JsonArray question = conversation.say(model, "run it");

        // the answer ends with the call that waits: no result, and no message about an empty answer
        Assertions.assertEquals(4, question.size(), question::toString);
        Assertions.assertTrue(resultOf(question, "tool_call_1").startsWith("SUCCESS: "));
        Assertions.assertEquals("I will run it.", question.get(2).getAsJsonObject().get("content").getAsString());
        Assertions.assertEquals("tool_call_2", last(question).getAsJsonObject("toolCall").get("id").getAsString());
        final JsonObject call = waitingCalls(question).getFirst();
        Assertions.assertEquals("tool_call_2", call.getAsJsonObject("toolExecutionRequest").get("id").getAsString());
        Assertions.assertEquals("runPipeline", call.getAsJsonObject("toolExecutionRequest").get("name").getAsString());
        final JsonObject arguments = JsonParser
                .parseString(call.getAsJsonObject("toolExecutionRequest").get("arguments").getAsString()).getAsJsonObject();
        Assertions.assertEquals(CONFIG, arguments.get("config").getAsString());
        Assertions.assertTrue(call.get("approvalRequiredReason").getAsString().contains("not as a dry run"), call::toString);

        final JsonArray answer = conversation.decide(model, "tool_call_2");
        Assertions.assertEquals(2, answer.size(), answer::toString);
        final String result = resultOf(answer, "tool_call_2");
        Assertions.assertTrue(result.startsWith("SUCCESS: ") && result.contains("row1"), result);
        Assertions.assertEquals("It ran.", lastText(answer));
        Assertions.assertEquals(
                List.of("executed tool_call_1", "waits tool_call_2", "approved tool_call_2", "executed tool_call_2"),
                conversation.events);

        // the conversation goes on as after any other answer
        Assertions.assertEquals("You are welcome.", lastText(conversation.say(model.thenResponds("You are welcome."), "thanks")));
    }

    /** The model must go on from what it saw when it made the call, although LangChain4j resumes from the memory alone. */
    @Test
    public void testResumedModelSeesTheSameConversation() {
        final MockChatModel model = MockChatModel
                .thatResponds("Hello.")
                .thenCallsTool("launchPipeline", LAUNCH)
                .thenResponds("As you wish.");
        final Conversation conversation = new Conversation();
        conversation.say(model, "hi");
        conversation.say(model, "launch it");
        conversation.decide(model);

        final List<ChatMessage> before = model.requests().get(1).messages();
        final List<ChatMessage> after = model.requests().get(2).messages();
        Assertions.assertEquals(1, only(SystemMessage.class, after).size());
        Assertions.assertTrue(only(SystemMessage.class, after).getFirst().text().contains("launchPipeline"));
        Assertions.assertEquals(only(SystemMessage.class, before), only(SystemMessage.class, after));
        Assertions.assertEquals(2, only(UserMessage.class, after).size());
        Assertions.assertTrue(only(UserMessage.class, after).getLast().singleText().contains("canvas: before"));
        Assertions.assertTrue(only(UserMessage.class, after).getLast().singleText().contains("the module `input` selected"));
        Assertions.assertEquals(only(UserMessage.class, before), only(UserMessage.class, after));
        Assertions.assertEquals(
                model.requests().get(1).toolSpecifications(), model.requests().get(2).toolSpecifications());

        // what follows the user's message: the call and its result
        final List<ChatMessage> tail = after.subList(after.size() - 2, after.size());
        Assertions.assertEquals("tool_call_1", ((AiMessage) tail.getFirst()).toolExecutionRequests().getFirst().id());
        Assertions.assertEquals(ToolApproval.REJECTED, ((ToolExecutionResultMessage) tail.getLast()).text());
    }

    @Test
    public void testDecisionsApplyToTheirOwnCall() {
        final MockChatModel model = MockChatModel
                .thatResponds(AiMessage.from(List.of(
                        MockChatModel.toolCall("runPipeline", DRY_RUN),
                        MockChatModel.toolCall("launchPipeline", LAUNCH),
                        MockChatModel.toolCall("runPipeline", RUN))))
                .thenResponds("Only the run.");
        final Conversation conversation = new Conversation();
        final JsonArray question = conversation.say(model, "do everything");
        // no call of the turn runs before the decision, also not the dry run, which needs none
        Assertions.assertEquals(3, question.size(), question::toString);
        Assertions.assertEquals(List.of("tool_call_2", "tool_call_3"), waitingCalls(question).stream()
                .map(call -> call.getAsJsonObject("toolExecutionRequest").get("id").getAsString()).toList());

        final JsonArray answer = conversation.decide(model, "tool_call_3", "no_such_call");
        Assertions.assertTrue(resultOf(answer, "tool_call_1").startsWith("SUCCESS: "), answer::toString);
        Assertions.assertEquals(ToolApproval.REJECTED, resultOf(answer, "tool_call_2"));
        Assertions.assertTrue(resultOf(answer, "tool_call_3").contains("row1"), answer::toString);
        Assertions.assertEquals("Only the run.", lastText(answer));
        Assertions.assertFalse(conversation.events.contains("executed tool_call_2"), conversation.events::toString);
        Assertions.assertTrue(conversation.events.containsAll(List.of("rejected tool_call_2", "approved tool_call_3",
                "executed tool_call_1", "executed tool_call_3")), conversation.events::toString);
    }

    @Test
    public void testResumedTurnCanWaitAgain() {
        final MockChatModel model = MockChatModel
                .thatCallsTool("launchPipeline", LAUNCH)
                .thenCallsTool("launchPipeline", LAUNCH)
                .thenResponds("I stop.");
        final Conversation conversation = new Conversation();
        conversation.say(model, "launch it");
        final JsonArray again = conversation.decide(model);
        Assertions.assertEquals(ToolApproval.REJECTED, resultOf(again, "tool_call_1"));
        Assertions.assertEquals(1, waitingCalls(again).size(), again::toString);

        final JsonArray answer = conversation.decide(model);
        Assertions.assertEquals(ToolApproval.REJECTED, resultOf(answer, "tool_call_2"));
        Assertions.assertEquals("I stop.", lastText(answer));
    }

    @Test
    public void testMessageInsteadOfDecision() {
        final MockChatModel model = MockChatModel
                .thatCallsTool("launchPipeline", LAUNCH)
                .thenResponds("I wait.")
                .thenResponds("Still here.");
        final Conversation conversation = new Conversation();
        conversation.say(model, "launch it");
        final JsonArray answer = conversation.say(model, "wait, change the sink first");
        Assertions.assertEquals(1, answer.size(), answer::toString);
        Assertions.assertEquals("I wait.", lastText(answer));
        conversation.say(model, "ok");

        // the model API needs a result for the call: the model learns that it did not run, also in later requests
        for (final int request : new int[]{1, 2}) {
            final List<ToolExecutionResultMessage> results =
                    only(ToolExecutionResultMessage.class, model.requests().get(request).messages());
            Assertions.assertEquals(1, results.size());
            Assertions.assertEquals("tool_call_1", results.getFirst().id());
            Assertions.assertEquals(ToolApproval.SKIPPED, results.getFirst().text());
        }
        Assertions.assertEquals(List.of("waits tool_call_1"), conversation.events);
    }

    /** The browser keeps the conversation, so it could send the same decision again, e.g. from a second tab. */
    @Test
    public void testRequestIsAnsweredOnce() {
        final MockChatModel model = MockChatModel.thatCallsTool("runPipeline", RUN).thenResponds("It ran.");
        final Conversation conversation = new Conversation();
        conversation.say(model, "run it");
        final Conversation secondTab = new Conversation();
        secondTab.history.addAll(conversation.history.deepCopy());

        Assertions.assertTrue(resultOf(conversation.decide(model, "tool_call_1"), "tool_call_1").contains("row1"));

        final JsonArray answer = secondTab.decide(model, "tool_call_1");
        Assertions.assertEquals(ToolApproval.ANSWERED_BEFORE, resultOf(answer, "tool_call_1"));
        Assertions.assertEquals(PipelineAgent.ANSWERED_BEFORE_MESSAGE, lastText(answer));
        Assertions.assertEquals(List.of(), secondTab.events);
        Assertions.assertEquals(2, model.requests().size());
    }

    /** The outcome of an approved call must reach the user also when the model cannot be asked again. */
    @Test
    public void testErrorAfterApprovedCallKeepsItsResult() {
        final MockChatModel model = MockChatModel
                .thatCallsTool("runPipeline", RUN)
                .thenFails(new IllegalStateException("model unavailable"))
                .thenResponds("It ran.");
        final Conversation conversation = new Conversation();
        conversation.say(model, "run it");
        final JsonArray answer = conversation.decide(model, "tool_call_1");
        Assertions.assertTrue(resultOf(answer, "tool_call_1").contains("row1"), answer::toString);
        Assertions.assertTrue(lastText(answer).contains("model unavailable"), answer::toString);
        Assertions.assertEquals("error model unavailable", conversation.events.getLast());

        // the user can go on, and the model finds the result
        Assertions.assertEquals("It ran.", lastText(conversation.say(model, "what happened?")));
        Assertions.assertTrue(only(ToolExecutionResultMessage.class, model.lastRequest().messages())
                .getFirst().text().contains("row1"));
    }

    @Test
    public void testErrorBeforeAnyCallRan() {
        final MockChatModel model = MockChatModel.thatCallsTool("runPipeline", RUN);
        final Conversation conversation = new Conversation();
        conversation.say(model, "run it");
        // the call of the turn is not the one the request is about
        last(conversation.history).getAsJsonObject("toolCall").addProperty("name", "launchPipeline");
        final JsonArray answer = conversation.decide(model, "tool_call_1");
        Assertions.assertEquals(ToolApproval.FAILED, resultOf(answer, "tool_call_1"));
        Assertions.assertTrue(lastText(answer).startsWith("An error occurred: "), answer::toString);
        Assertions.assertFalse(conversation.events.contains("executed tool_call_1"), conversation.events::toString);
    }

    @Test
    public void testDecisionWithoutWaitingCall() {
        final Conversation conversation = new Conversation();
        conversation.say(MockChatModel.thatResponds("Hello."), "hi");
        final MockChatModel model = MockChatModel.thatResponds("unused");
        Assertions.assertThrows(IllegalArgumentException.class, () -> conversation.decide(model, "tool_call_1"));
        Assertions.assertEquals(0, model.requests().size());
    }

    /** A decision that cannot be read runs nothing, and the user can still decide. */
    @Test
    public void testUnreadableDecision() {
        final MockChatModel model = MockChatModel.thatCallsTool("runPipeline", RUN).thenResponds("It ran.");
        final Conversation conversation = new Conversation();
        conversation.say(model, "run it");
        final JsonObject body = conversation.createBody();
        body.addProperty(PipelineAgent.FIELD_APPROVED_TOOL_CALLS, "tool_call_1");
        Assertions.assertThrows(RuntimeException.class, () -> conversation.request(model, body));
        Assertions.assertEquals(List.of("waits tool_call_1"), conversation.events);

        Assertions.assertTrue(resultOf(conversation.decide(model, "tool_call_1"), "tool_call_1").contains("row1"));
    }

}
