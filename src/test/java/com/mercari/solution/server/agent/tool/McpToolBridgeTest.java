package com.mercari.solution.server.agent.tool;

import com.mercari.solution.util.pipeline.AssemblyEffects;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;

/** The agent tools are wrappers over the MCP tools: every wrapped name must exist and errors must be prefixed. */
public class McpToolBridgeTest {

    @Test
    public void testWrappedToolsExist() {
        for (final String name : new String[]{"list-modules", "read-docs", "search-code", "read-source", "resolve-stack-trace",
                "find-module-source", "get-job", "get-job-logs", "get-job-progress", "list-job-errors", "list-failed-jobs", "run-pipeline",
                "validate-feature", "launch-pipeline"}) {
            Assertions.assertDoesNotThrow(() -> com.mercari.solution.server.mcp.tool.Tool.find(name), name);
        }
        Assertions.assertThrows(IllegalArgumentException.class, () -> com.mercari.solution.server.mcp.tool.Tool.find("no-such-tool"));
    }

    @Test
    public void testDocsWrappers() {
        final DocsReader docs = DocsReader.create();
        Assertions.assertTrue(docs.readDocs("transform/feature", null, null, null, null).contains("# Feature Transform Module"));
        Assertions.assertTrue(docs.readDocs("source/nosuchmodule", null, null, null, null).startsWith("ERROR"));
        Assertions.assertTrue(docs.readDocs(null, "module/common/filter.md", null, null, null).length() > 100);
        Assertions.assertTrue(docs.readDocs(null, "../outside.md", null, null, null).startsWith("ERROR"));
        final String listed = docs.listModules(DocsReader.ModuleType.transform);
        Assertions.assertTrue(listed.contains("## transform modules") && listed.contains("feature"), listed);
        Assertions.assertTrue(docs.listModules(null).contains("## source modules"));
    }

    @Test
    public void testRunAndValidateWrappers() {
        final String config = """
                sources:
                  - name: input
                    module: create
                    parameters:
                      type: element
                      schema: {fields: [{name: id, type: string}]}
                      elements: [{id: a}]
                sinks:
                  - name: out
                    module: debug
                    inputs: [input]
                """;
        final String ok = PipelineExecutor.create().execute(config, true, null);
        Assertions.assertTrue(ok.startsWith("SUCCESS: "), ok);
        final String bad = PipelineExecutor.create().execute(config.replace("module: debug", "module: nosuchsink"), true, null);
        Assertions.assertTrue(bad.startsWith("ERROR"), bad);
        Assertions.assertTrue(McpToolBridge.call("unknown-tool", Map.of()).startsWith("ERROR: unknown mcp tool"));
    }

    /** To find out the schema, the source runs its prepareCalls: a call must not do so unless the user approved it. */
    @Test
    public void testOnlyApprovedCallActs() throws SQLException {
        final String config = """
                sources:
                  - name: input
                    module: jdbc
                    parameters:
                      driver: org.h2.Driver
                      url: "jdbc:h2:mem:bridge"
                      user: sa
                      password: pw
                      query: SELECT ID FROM T
                      prepareCalls: ["INSERT INTO T VALUES (1)"]
                sinks:
                  - {name: out, module: debug, inputs: [input]}
                """;
        try (final Connection connection = DriverManager.getConnection("jdbc:h2:mem:bridge", "sa", "pw")) {
            connection.createStatement().execute("CREATE TABLE T (ID INT)");
            final String refused = PipelineExecutor.create().execute(config, true, null);
            Assertions.assertTrue(refused.startsWith("ERROR") && refused.contains(AssemblyEffects.REFUSED), refused);
            Assertions.assertEquals(0, count(connection));

            final Map<String, Object> arguments = McpToolBridge.args("config", config, "dryRun", true);
            final String done = McpToolBridge.callApproved("run-pipeline", arguments, "SUCCESS: ");
            Assertions.assertTrue(done.startsWith("SUCCESS: "), done);
            Assertions.assertEquals(1, count(connection));
        }
    }

    private static int count(final Connection connection) throws SQLException {
        try (final ResultSet rows = connection.createStatement().executeQuery("SELECT COUNT(*) FROM T")) {
            rows.next();
            return rows.getInt(1);
        }
    }

    /** Only its prompt tells the model what these results mean. */
    @Test
    public void testPromptExplainsResults() throws IOException {
        try (final InputStream in = getClass().getResourceAsStream("/server/agents/prompts/pipeline-builder-system.md")) {
            final String prompt = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            Assertions.assertTrue(prompt.contains("`" + AssemblyEffects.REFUSED + " ...`"));
            Assertions.assertTrue(prompt.contains("`LEFT OUT of this call ...`"));
            Assertions.assertTrue(McpToolBridge.LEFT_OUT.startsWith("LEFT OUT of this call"));
        }
    }

    /** The model has to tell the user what a run will do that the dry run did not. */
    @Test
    public void testResultNamesWhatIsLeftOut() {
        final String result = PipelineExecutor.create().execute("""
                options: {streaming: true}
                sources:
                  - name: input
                    module: pubsub
                    schema: {fields: [{name: id, type: string}]}
                    parameters:
                      subscription: projects/no-such-project/subscriptions/messages
                      format: json
                      seek: {time: current_timestamp}
                sinks:
                  - {name: out, module: debug, inputs: [input]}
                """, true, null);
        Assertions.assertTrue(result.startsWith("SUCCESS: "), result);
        Assertions.assertTrue(result.endsWith("\n\n" + McpToolBridge.LEFT_OUT
                + "\n- source input moves the position of the subscription projects/no-such-project/subscriptions/messages (seek)"), result);
    }

}
