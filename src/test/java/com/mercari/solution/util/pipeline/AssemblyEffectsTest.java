package com.mercari.solution.util.pipeline;

import com.mercari.solution.MPipeline;
import com.mercari.solution.config.Config;
import com.mercari.solution.module.MCollection;
import com.mercari.solution.util.domain.db.JdbcUtil;
import com.mercari.solution.util.domain.db.Properties;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.testing.TestPipeline;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;

/**
 * What is left out or refused while a pipeline is loaded and assembled without effects. The tests need no service: a
 * check that is missing shows as another error, because the services they name do not exist.
 */
public class AssemblyEffectsTest {

    private final transient TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);
    private final List<String> leftOut = new ArrayList<>();

    private <T> T without(final Callable<T> action) {
        return AssemblyEffects.without(leftOut, () -> {
            try {
                return action.call();
            } catch (final RuntimeException e) {
                throw e;
            } catch (final Exception e) {
                throw new IllegalArgumentException(e);
            }
        });
    }

    private Map<String, MCollection> assemble(final String configText) {
        return without(() -> MPipeline.apply(pipeline, Config.load(configText)));
    }

    private static void assertRefused(final String effect, final Executable action) {
        final Throwable error = Assertions.assertThrows(Throwable.class, action);
        for (Throwable e = error; e != null; e = e.getCause()) {
            if (e.getMessage() != null && e.getMessage().startsWith(AssemblyEffects.REFUSED)) {
                Assertions.assertTrue(e.getMessage().contains(effect), e.getMessage());
                return;
            }
        }
        Assertions.fail("not refused", error);
    }

    @Test
    public void testScope() {
        Assertions.assertTrue(AssemblyEffects.allows("a"));
        AssemblyEffects.require("b");

        without(() -> {
            Assertions.assertFalse(AssemblyEffects.allows("a"));
            assertRefused("b", () -> AssemblyEffects.require("b"));
            // the end of an inner scope must not end the outer one
            AssemblyEffects.without(new ArrayList<>(), () -> AssemblyEffects.allows("inner"));
            Assertions.assertFalse(AssemblyEffects.allows("c"));
            return null;
        });
        Assertions.assertThrows(UnsupportedOperationException.class, () -> without(() -> {
            throw new UnsupportedOperationException();
        }));

        Assertions.assertEquals(List.of("a", "c"), leftOut);
        Assertions.assertTrue(AssemblyEffects.allows("a"));
        AssemblyEffects.require("b");
    }

    @Test
    public void testConfigFromSubscription() {
        final String subscription = "projects/no-such-project/subscriptions/messages";
        assertRefused(subscription, () -> assemble(subscription));
        assertRefused(subscription, () -> assemble("""
                system:
                  imports:
                    - files: ["%s"]
                """.formatted(subscription)));
    }

    @Test
    public void testSeek() {
        pipeline.getOptions().as(StreamingOptions.class).setStreaming(true);
        final Map<String, MCollection> outputs = assemble("""
                sources:
                  - name: input
                    module: pubsub
                    schema: {fields: [{name: id, type: string}]}
                    parameters:
                      subscription: projects/no-such-project/subscriptions/messages
                      format: json
                      seek: {time: current_timestamp}
                """);
        Assertions.assertNotNull(outputs.get("input").getSchema().getField("id"));
        Assertions.assertEquals(List.of(
                "source input moves the position of the subscription projects/no-such-project/subscriptions/messages (seek)"), leftOut);
    }

    @Test
    public void testPrepareCalls() throws SQLException {
        final List<String> prepareCalls = List.of("INSERT INTO T VALUES (1)");
        try (final Connection connection = DriverManager.getConnection("jdbc:h2:mem:prepareCalls")) {
            connection.createStatement().execute("CREATE TABLE T (ID INT)");
            assertRefused("prepareCalls", () -> without(
                    () -> JdbcUtil.createAvroSchemaFromQuery(connection, "SELECT ID FROM T", prepareCalls)));
            Assertions.assertEquals(0, count(connection));

            // a dry run that the user makes runs them
            JdbcUtil.createAvroSchemaFromQuery(connection, "SELECT ID FROM T", prepareCalls);
            Assertions.assertEquals(1, count(connection));
        }
    }

    private static int count(final Connection connection) throws SQLException {
        try (final ResultSet rows = connection.createStatement().executeQuery("SELECT COUNT(*) FROM T")) {
            rows.next();
            return rows.getInt(1);
        }
    }

    /** H2 opens its database in this process and runs SQL of the URL, so every way to connect has to refuse it. */
    @Test
    public void testDatabaseInThisProcess() {
        final String driver = "org.h2.Driver";
        final String path = "target/assembly-effects/" + UUID.randomUUID();
        final String url = "jdbc:h2:file:./" + path;
        final String effect = "can run code in this process";
        assertRefused(effect, () -> without(() -> JdbcUtil.createDataSource(driver, url, "sa", "")));
        assertRefused(effect, () -> without(() -> JdbcUtil.createAvroSchemaFromTable(driver, url, "sa", "", "T")));
        assertRefused(effect, () -> without(() -> JdbcUtil.createAvroSchemaFromQuery(driver, url, "sa", "", "SELECT 1", null)));
        assertRefused(effect, () -> without(() -> Properties.createDataSource(url, "sa", "", Map.of())));
        assertRefused(effect, () -> assemble("""
                sources:
                  - name: input
                    module: jdbc
                    parameters: {driver: %s, url: "%s", user: sa, password: "", query: SELECT 1 AS ID}
                """.formatted(driver, url)));
        Assertions.assertFalse(Files.exists(Path.of(path + ".mv.db")));
    }

    /** A dry run has to connect to a database server to find out schemas. */
    @Test
    public void testDatabaseServer() {
        for (final String url : List.of("jdbc:postgresql://localhost:1/db", "jdbc:mysql://localhost:1/db")) {
            final Throwable e = Assertions.assertThrows(IllegalArgumentException.class, () -> without(
                    () -> JdbcUtil.createAvroSchemaFromTable("org.postgresql.Driver", url, "user", "password", "T")));
            Assertions.assertInstanceOf(SQLException.class, e.getCause(), url);
        }
    }

    @Test
    public void testFunctionFromJar() {
        assertRefused("from a jar", () -> assemble("""
                sources:
                  - name: input
                    module: create
                    parameters: {type: element, schema: {fields: [{name: id, type: string}]}, elements: [{id: a}]}
                transforms:
                  - name: query
                    module: beamsql
                    inputs: [input]
                    parameters:
                      ddl: "CREATE FUNCTION f USING jar 'no-such.jar'"
                      sql: "SELECT f(id) AS x FROM input"
                """));
    }

}
