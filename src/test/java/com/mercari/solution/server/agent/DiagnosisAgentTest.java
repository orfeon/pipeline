package com.mercari.solution.server.agent;

import dev.langchain4j.test.mock.MockChatModel;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

public class DiagnosisAgentTest {

    /** Nobody is there to repeat a diagnosis, so a wrong argument of the model must not end it. */
    @Test
    public void testWrongArgumentsGoBackToTheModel() {
        final MockChatModel model = MockChatModel
                .thatCallsTool("listModules", Map.of("type", "noSuchType"))
                .thenResponds("{\"summary\": \"done\"}");
        Assertions.assertEquals("{\"summary\": \"done\"}", DiagnosisAgent.diagnose(model, "job failed"));
        Assertions.assertTrue(model.lastRequest().messages().getLast().toString().contains("ERROR: "),
                () -> model.lastRequest().messages().getLast().toString());
    }

}
