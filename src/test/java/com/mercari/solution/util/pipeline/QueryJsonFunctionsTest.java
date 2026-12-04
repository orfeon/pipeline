package com.mercari.solution.util.pipeline;

import com.mercari.solution.module.MElement;
import com.mercari.solution.module.Schema;
import com.mercari.solution.util.pipeline.udf.JsonFunctions;
import org.joda.time.Instant;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * {@code JSON_TO_MAP} / {@code JSON_ENTRIES}: the members of a JSON object as a map / an array
 * of entries, which {@code UNNEST} expands into rows.
 */
public class QueryJsonFunctionsTest {

    private static final Instant TIMESTAMP = Instant.parse("2026-10-03T00:00:00Z");

    private static final String ODDS = """
            {"8-11": 1.40, "1-8": 250, "2-3": null, "meta": {"a": [1, 2]}, "label": "x y", "fixed": true}""";

    private static Schema inputSchema() {
        return Schema.of(List.of(
                Schema.Field.of("id", Schema.FieldType.STRING),
                Schema.Field.of("odds", Schema.FieldType.JSON),
                Schema.Field.of("series", Schema.FieldType.array(Schema.FieldType.JSON))));
    }

    private static MElement input(final String odds) {
        final Map<String, Object> values = new HashMap<>();
        values.put("id", "a");
        values.put("odds", odds);
        values.put("series", List.of("{\"1-2\": 3.5, \"1-3\": 12.0}", "{\"1-2\": 3.6, \"1-3\": null}"));
        return MElement.of(values, TIMESTAMP);
    }

    private static List<Map<String, Object>> evaluate(final Query query, final String odds) {
        query.setup();
        try {
            final List<Map<String, Object>> outputs = new ArrayList<>();
            for (final MElement output : query.execute(List.of(input(odds)), TIMESTAMP)) {
                outputs.add(output.asPrimitiveMap());
            }
            return outputs;
        } finally {
            query.teardown();
        }
    }

    private static Map<String, Object> row(final Object... keyValues) {
        final Map<String, Object> row = new HashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            row.put((String) keyValues[i], keyValues[i + 1]);
        }
        return row;
    }

    @Test
    public void testMapToRows() {
        // One row per key; the values are text, cast after the expansion.
        final Query query = Query.of("INPUT", inputSchema(), """
                SELECT i.id, m.k AS pair, CAST(m.v AS DOUBLE) AS odds
                FROM INPUT AS i CROSS JOIN UNNEST(JSON_TO_MAP(i.odds)) AS m(k, v)
                WHERE m.k LIKE '%-%'
                """);
        final Schema schema = query.getOutputSchema();
        Assertions.assertEquals(Schema.Type.string, schema.getField("pair").getFieldType().getType());
        Assertions.assertEquals(Schema.Type.float64, schema.getField("odds").getFieldType().getType());

        Assertions.assertEquals(List.of(
                row("id", "a", "pair", "8-11", "odds", 1.4d),
                row("id", "a", "pair", "1-8", "odds", 250d),
                row("id", "a", "pair", "2-3", "odds", null)), evaluate(query, ODDS));
    }

    @Test
    public void testMapToArrayOfStructs() {
        final Query query = Query.of("INPUT", inputSchema(), """
                SELECT i.id,
                  ARRAY(SELECT m.k AS pair, CAST(m.v AS DOUBLE) AS odds
                        FROM UNNEST(JSON_TO_MAP(i.odds)) AS m(k, v) WHERE m.k LIKE '%-%') AS odds
                FROM INPUT AS i
                """);
        final Schema element = query.getOutputSchema().getField("odds")
                .getFieldType().getArrayValueType().getElementSchema();
        Assertions.assertEquals(Schema.Type.string, element.getField("pair").getFieldType().getType());
        Assertions.assertEquals(Schema.Type.float64, element.getField("odds").getFieldType().getType());

        Assertions.assertEquals(List.of(
                row("pair", "8-11", "odds", 1.4d),
                row("pair", "1-8", "odds", 250d),
                row("pair", "2-3", "odds", null)), evaluate(query, ODDS).getFirst().get("odds"));
    }

    @Test
    public void testValuesAreText() {
        // A map column is output as map<string, string>; every value is its text.
        final Query query = Query.of("INPUT", inputSchema(), """
                SELECT JSON_TO_MAP(i.odds) AS m, JSON_TO_MAP(i.odds)['8-11'] AS favorite
                FROM INPUT AS i
                """);
        final Schema.FieldType map = query.getOutputSchema().getField("m").getFieldType();
        Assertions.assertEquals(Schema.Type.map, map.getType());
        Assertions.assertEquals(Schema.Type.string, map.getMapValueType().getType());

        final Map<String, Object> output = evaluate(query, ODDS).getFirst();
        final Map<String, Object> expected = new HashMap<>();
        expected.put("8-11", "1.40"); // a number as it is written
        expected.put("1-8", "250");
        expected.put("2-3", null);
        expected.put("meta", "{\"a\":[1,2]}"); // a nested value as compact JSON text
        expected.put("label", "x y");
        expected.put("fixed", "true");
        Assertions.assertEquals(expected, output.get("m"));
        Assertions.assertEquals("1.40", output.get("favorite"));
    }

    @Test
    public void testEntries() {
        // The field names key / val need no quoting; the order is the document's.
        final Query query = Query.of("INPUT", inputSchema(), """
                SELECT e.key AS k, e.val AS v, o AS ord
                FROM INPUT AS i CROSS JOIN UNNEST(JSON_ENTRIES(i.odds)) WITH ORDINALITY AS e(key, val, o)
                """);
        final List<Map<String, Object>> outputs = evaluate(query, "{\"b\": 1, \"a\": \"x\", \"b\": 2}");
        Assertions.assertEquals(List.of("b", "a", "b"), outputs.stream().map(o -> o.get("k")).toList());
        // a repeated key is kept (JSON_TO_MAP keeps its last value)
        Assertions.assertEquals(List.of("1", "x", "2"), outputs.stream().map(o -> o.get("v")).toList());

        final Query fields = Query.of("INPUT", inputSchema(), """
                SELECT e.key AS k, e.val AS v FROM INPUT AS i CROSS JOIN UNNEST(JSON_ENTRIES(i.odds)) AS e
                """);
        Assertions.assertEquals(List.of(row("k", "b", "v", "1"), row("k", "a", "v", "x"), row("k", "b", "v", "2")),
                evaluate(fields, "{\"b\": 1, \"a\": \"x\", \"b\": 2}"));

        final Query column = Query.of("INPUT", inputSchema(),
                "SELECT JSON_ENTRIES(i.odds) AS es, JSON_TO_MAP(i.odds) AS m FROM INPUT AS i");
        final Schema element = column.getOutputSchema().getField("es")
                .getFieldType().getArrayValueType().getElementSchema();
        Assertions.assertEquals(List.of("key", "val"),
                element.getFields().stream().map(Schema.Field::getName).toList());
        final Map<String, Object> output = evaluate(column, "{\"b\": 1, \"a\": \"x\", \"b\": 2}").getFirst();
        Assertions.assertEquals(List.of(row("key", "b", "val", "1"), row("key", "a", "val", "x"),
                row("key", "b", "val", "2")), output.get("es"));
        Assertions.assertEquals(Map.of("b", "2", "a", "x"), output.get("m"));
    }

    @Test
    public void testNotAnObjectIsEmpty() {
        final Query query = Query.of("INPUT", inputSchema(), """
                SELECT JSON_TO_MAP(i.odds) AS m, JSON_ENTRIES(i.odds) AS es,
                  (SELECT COUNT(*) FROM UNNEST(JSON_TO_MAP(i.odds)) AS m(k, v)) AS n
                FROM INPUT AS i
                """);
        // NULL, text that is not JSON, JSON that is not an object, a cut-off object, text after the object
        for (final String odds : Arrays.asList(null, "", "abc", "[1, 2]", "1.5", "\"x\"", "{\"a\": 1", "{\"a\": 1} x")) {
            final Map<String, Object> output = evaluate(query, odds).getFirst();
            Assertions.assertEquals(Map.of(), output.get("m"), "JSON_TO_MAP of: " + odds);
            Assertions.assertEquals(List.of(), output.get("es"), "JSON_ENTRIES of: " + odds);
            // ... which UNNEST expands into no row (the UNNEST of a NULL map would fail)
            Assertions.assertEquals(0L, ((Number) output.get("n")).longValue(), "rows of: " + odds);
        }
        Assertions.assertEquals(Map.of(), evaluate(query, "{}").getFirst().get("m"));

        // Text that is not JSON inside a nested value is refused as it is at the top level
        // (an unquoted name, single quotes, an empty array element, a comment, NaN).
        for (final String odds : List.of(
                "{b: 1}", "{\"a\": {b: 1}, \"c\": 2}", "{\"a\": {'b': 1}}", "{\"a\": [1,,2]}",
                "{\"a\": [1, /* x */ 2]}", "{\"a\": [NaN]}", "{\"a\": {\"b\": 1}, \"c\": [1, 2}")) {
            final Map<String, Object> output = evaluate(query, odds).getFirst();
            Assertions.assertEquals(Map.of(), output.get("m"), "JSON_TO_MAP of: " + odds);
            Assertions.assertEquals(List.of(), output.get("es"), "JSON_ENTRIES of: " + odds);
        }
        // ... and a valid nested value is its compact text
        Assertions.assertEquals(Map.of("a", "{\"b\":[1,2.50,null]}", "c", "2"),
                evaluate(query, "{\"a\": {\"b\": [1, 2.50, null]}, \"c\": 2}").getFirst().get("m"));

        // the element is dropped by a CROSS JOIN and kept by a LEFT JOIN
        final String from = "SELECT i.id, m.k FROM INPUT AS i %s JOIN UNNEST(JSON_TO_MAP(i.odds)) AS m(k, v) %s";
        Assertions.assertEquals(List.of(),
                evaluate(Query.of("INPUT", inputSchema(), String.format(from, "CROSS", "")), null));
        Assertions.assertEquals(List.of(row("id", "a", "k", null)),
                evaluate(Query.of("INPUT", inputSchema(), String.format(from, "LEFT", "ON TRUE")), "[1]"));
    }

    @Test
    public void testSeriesOfObjects() {
        // An array of JSON objects (one per time point): rows per point and key ...
        final Query rows = Query.of("INPUT", inputSchema(), """
                SELECT i.id, p.ord AS t, m.k AS pair, CAST(m.v AS DOUBLE) AS odds
                FROM INPUT AS i
                CROSS JOIN UNNEST(i.series) WITH ORDINALITY AS p(js, ord)
                CROSS JOIN UNNEST(JSON_TO_MAP(p.js)) AS m(k, v)
                """);
        Assertions.assertEquals(List.of(
                row("id", "a", "t", 1, "pair", "1-2", "odds", 3.5d),
                row("id", "a", "t", 1, "pair", "1-3", "odds", 12d),
                row("id", "a", "t", 2, "pair", "1-2", "odds", 3.6d),
                row("id", "a", "t", 2, "pair", "1-3", "odds", null)), evaluate(rows, ODDS));

        // ... or one array of points, each with its array of odds
        final Query nested = Query.of("INPUT", inputSchema(), """
                SELECT i.id,
                  ARRAY(SELECT p.ord AS t,
                               ARRAY(SELECT m.k AS pair, CAST(m.v AS DOUBLE) AS odds
                                     FROM UNNEST(JSON_TO_MAP(p.js)) AS m(k, v)) AS odds
                        FROM UNNEST(i.series) WITH ORDINALITY AS p(js, ord)) AS points
                FROM INPUT AS i
                """);
        Assertions.assertEquals(List.of(
                row("t", 1, "odds", List.of(row("pair", "1-2", "odds", 3.5d), row("pair", "1-3", "odds", 12d))),
                row("t", 2, "odds", List.of(row("pair", "1-2", "odds", 3.6d), row("pair", "1-3", "odds", null)))),
                evaluate(nested, ODDS).getFirst().get("points"));
    }

    @Test
    public void testOverWithTable() {
        // The points are expanded in a WITH table, the odds of each point rebuilt over it.
        final Query query = Query.of("INPUT", inputSchema(), """
                WITH points AS (
                  SELECT i.id, p.ord AS t, p.js AS js
                  FROM INPUT AS i CROSS JOIN UNNEST(i.series) WITH ORDINALITY AS p(js, ord))
                SELECT points.id, points.t,
                  ARRAY(SELECT m.k AS pair, CAST(m.v AS DOUBLE) AS odds
                        FROM UNNEST(JSON_TO_MAP(points.js)) AS m(k, v)) AS odds
                FROM points
                """);
        Assertions.assertEquals(List.of(
                row("id", "a", "t", 1, "odds", List.of(row("pair", "1-2", "odds", 3.5d), row("pair", "1-3", "odds", 12d))),
                row("id", "a", "t", 2, "odds", List.of(row("pair", "1-2", "odds", 3.6d), row("pair", "1-3", "odds", null)))),
                evaluate(query, ODDS));
    }

    @Test
    public void testFunctions() {
        Assertions.assertEquals(Map.of(), JsonFunctions.jsonToMap(null));
        Assertions.assertEquals(List.of(), JsonFunctions.jsonEntries(null));
        Assertions.assertEquals(List.of("z", "a"), List.copyOf(JsonFunctions.jsonToMap("{\"z\": 1, \"a\": 2}").keySet()));
        // a number keeps its text, whatever its size
        Assertions.assertEquals(Map.of("n", "12345678901234567890.5", "e", "1e3"),
                JsonFunctions.jsonToMap("{\"n\": 12345678901234567890.5, \"e\": 1e3}"));
        // a broken value makes the whole text invalid: no member read before it is kept
        Assertions.assertEquals(Map.of(), JsonFunctions.jsonToMap("{\"x\": 1, \"a\": {\"b\": }}"));
        Assertions.assertEquals(List.of(), JsonFunctions.jsonEntries("{\"x\": 1, \"a\": {\"b\": }}"));
    }

}
