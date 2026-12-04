package com.mercari.solution.util.pipeline;

import com.mercari.solution.module.DataType;
import com.mercari.solution.module.MElement;
import com.mercari.solution.module.Schema;
import com.mercari.solution.util.schema.converter.ElementToAvroConverter;
import com.mercari.solution.util.pipeline.lookup.LookupBatch;
import com.mercari.solution.util.pipeline.lookup.LookupKey;
import com.mercari.solution.util.pipeline.lookup.LookupRequest;
import com.mercari.solution.util.pipeline.lookup.LookupSource;
import org.joda.time.Instant;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class QueryTest {

    private static final Instant TIMESTAMP = Instant.parse("2025-05-01T00:00:00Z");

    /**
     * In-memory lookup source for tests: full rows are held in schema column
     * order and filtered by the requested key prefix (point) or prefix + range.
     * Records the number of lookup invocations and the last batch size.
     */
    private static class MemoryLookupSource extends LookupSource {

        private final LinkedHashMap<String, Schema> schemas;
        private final HashMap<String, List<LookupKey>> keys;
        private final HashMap<String, List<Object[]>> rows;

        int lookupCount;
        int lastBatchSize;

        MemoryLookupSource(final String name) {
            super(name);
            this.schemas = new LinkedHashMap<>();
            this.keys = new HashMap<>();
            this.rows = new HashMap<>();
        }

        MemoryLookupSource withTable(final String table, final Schema schema,
                final List<LookupKey> candidates, final List<Object[]> tableRows) {
            schemas.put(table, schema);
            keys.put(table, candidates);
            rows.put(table, tableRows);
            return this;
        }

        @Override
        protected void setupInternal() {
        }

        @Override
        protected void closeInternal() {
        }

        @Override
        public Map<String, Schema> tableSchemas() {
            return schemas;
        }

        @Override
        public List<LookupKey> keyCandidates(final String table) {
            return keys.getOrDefault(table, List.of());
        }

        @Override
        public Iterable<Object[]> lookup(final String table, final String indexName,
                final LookupBatch batch, final int[] projects) {
            lookupCount++;
            lastBatchSize = batch.requests().size();

            final Schema schema = schemas.get(table);
            final List<String> keyColumns = keyColumns(table, indexName);
            final int[] keyIndexes = new int[keyColumns.size()];
            for (int i = 0; i < keyColumns.size(); i++) {
                keyIndexes[i] = indexOfField(schema, keyColumns.get(i));
            }

            final List<Object[]> result = new ArrayList<>();
            for (final Object[] row : rows.get(table)) {
                if (matches(row, keyIndexes, batch)) {
                    result.add(project(row, projects, schema.countFields()));
                }
            }
            return result;
        }

        private List<String> keyColumns(final String table, final String indexName) {
            for (final LookupKey candidate : keys.get(table)) {
                if (indexName == null ? candidate.isPrimaryKey()
                        : indexName.equals(candidate.indexName())) {
                    return candidate.columns();
                }
            }
            throw new IllegalStateException("unknown index: " + indexName);
        }

        @SuppressWarnings({"unchecked", "rawtypes"})
        private boolean matches(final Object[] row, final int[] keyIndexes,
                final LookupBatch batch) {
            for (final LookupRequest request : batch.requests()) {
                boolean prefixEquals = true;
                for (int i = 0; i < request.prefix().size(); i++) {
                    if (!request.prefix().get(i).equals(row[keyIndexes[i]])) {
                        prefixEquals = false;
                        break;
                    }
                }
                if (!prefixEquals) {
                    continue;
                }
                if (!request.isRange()) {
                    return true;
                }
                final Comparable value = (Comparable) row[keyIndexes[request.prefix().size()]];
                final int cl = value.compareTo(request.lower());
                final int cu = value.compareTo(request.upper());
                if ((cl > 0 || (cl == 0 && request.lowerInclusive()))
                        && (cu < 0 || (cu == 0 && request.upperInclusive()))) {
                    return true;
                }
            }
            return false;
        }

        private static Object[] project(final Object[] row, final int[] projects, final int all) {
            if (projects == null) {
                return row.clone();
            }
            final Object[] out = new Object[projects.length];
            for (int i = 0; i < projects.length; i++) {
                out[i] = row[projects[i]];
            }
            return out;
        }

        private static int indexOfField(final Schema schema, final String name) {
            for (int i = 0; i < schema.countFields(); i++) {
                if (schema.getField(i).getName().equals(name)) {
                    return i;
                }
            }
            throw new IllegalStateException("unknown field: " + name);
        }
    }

    private static Schema usersSchema() {
        return Schema.of(List.of(
                Schema.Field.of("userId", Schema.FieldType.INT64),
                Schema.Field.of("name", Schema.FieldType.STRING),
                Schema.Field.of("price", Schema.FieldType.FLOAT64)));
    }

    private static MemoryLookupSource usersSource() {
        return new MemoryLookupSource("mem")
                .withTable("users", usersSchema(),
                        List.of(LookupKey.primaryKey(List.of("userId"))),
                        List.of(
                                new Object[]{1L, "alice", 2.0d},
                                new Object[]{2L, "bob", 3.0d}));
    }

    private static Schema inputSchema() {
        return Schema.of(List.of(
                Schema.Field.of("userId", Schema.FieldType.INT64),
                Schema.Field.of("qty", Schema.FieldType.INT64)));
    }

    @Test
    public void testPointLookupJoin() {
        final MemoryLookupSource source = usersSource();
        final String sql = """
                SELECT
                  i.userId AS userId,
                  u.name AS name,
                  i.qty * u.price AS total
                FROM
                  INPUT AS i
                JOIN
                  mem.users AS u
                ON
                  u.userId = i.userId
                """;
        final Query query = Query.builder()
                .withInput("INPUT", inputSchema())
                .withSource(source)
                .withSql(sql)
                .build();

        final Schema outputSchema = query.getOutputSchema();
        Assertions.assertEquals(3, outputSchema.countFields());

        query.setup();
        try {
            final List<MElement> inputs = List.of(
                    MElement.of(Map.of("userId", 1L, "qty", 2L), TIMESTAMP),
                    MElement.of(Map.of("userId", 3L, "qty", 5L), TIMESTAMP));
            final List<MElement> outputs = query.execute(inputs, TIMESTAMP);

            // userId=3 has no match (INNER join drops it)
            Assertions.assertEquals(1, outputs.size());
            final MElement output = outputs.getFirst();
            Assertions.assertEquals(1L, output.getAsLong("userId"));
            Assertions.assertEquals("alice", output.getAsString("name"));
            Assertions.assertEquals(4.0d, output.getAsDouble("total"), 1e-9);

            // One batched lookup call for the whole input list, two key requests
            Assertions.assertEquals(1, source.lookupCount);
            Assertions.assertEquals(2, source.lastBatchSize);
        } finally {
            query.teardown();
        }
    }

    @Test
    public void testLeftLookupJoin() {
        final MemoryLookupSource source = usersSource();
        final String sql = """
                SELECT
                  i.userId AS userId,
                  u.name AS name
                FROM
                  INPUT AS i
                LEFT JOIN
                  mem.users AS u
                ON
                  u.userId = i.userId
                """;
        final Query query = Query.builder()
                .withInput("INPUT", inputSchema())
                .withSource(source)
                .withSql(sql)
                .build();

        query.setup();
        try {
            final List<MElement> inputs = List.of(
                    MElement.of(Map.of("userId", 1L, "qty", 2L), TIMESTAMP),
                    MElement.of(Map.of("userId", 3L, "qty", 5L), TIMESTAMP));
            final List<MElement> outputs = query.execute(inputs, TIMESTAMP);

            Assertions.assertEquals(2, outputs.size());
            final Map<Long, MElement> byUser = new HashMap<>();
            for (final MElement output : outputs) {
                byUser.put(output.getAsLong("userId"), output);
            }
            Assertions.assertEquals("alice", byUser.get(1L).getAsString("name"));
            Assertions.assertNull(byUser.get(3L).getPrimitiveValue("name"));
        } finally {
            query.teardown();
        }
    }

    @Test
    public void testStandaloneScanIsRejectedAtConstruction() {
        // Plan-time guard: a plan that would scan a lookup table can never
        // execute, so construction (submission time) rejects it — not the
        // per-element evaluation on the workers.
        final IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> Query.builder()
                        .withInput("INPUT", inputSchema())
                        .withSource(usersSource())
                        .withSql("SELECT userId, name FROM mem.users")
                        .build());
        Assertions.assertTrue(e.getMessage().contains("standalone scans are not supported"),
                "unexpected message: " + e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("users"),
                "message should name the table: " + e.getMessage());
    }

    @Test
    public void testNonKeyJoinConditionIsRejectedAtConstruction() {
        // A join condition that does not fit the key contract (equality on a
        // non-key column) leaves the join alone → the surviving lookup-table
        // scan is rejected at construction with the key-contract explanation.
        final String sql = """
                SELECT i.userId, u.price
                FROM INPUT AS i
                JOIN mem.users AS u ON u.name = i.tag
                """;
        final Schema input = Schema.of(List.of(
                Schema.Field.of("userId", Schema.FieldType.INT64),
                Schema.Field.of("tag", Schema.FieldType.STRING)));
        final IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> Query.builder()
                        .withInput("INPUT", input)
                        .withSource(usersSource())
                        .withSql(sql)
                        .build());
        Assertions.assertTrue(e.getMessage().contains("key-driven"),
                "unexpected message: " + e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("users"),
                "message should name the table: " + e.getMessage());
    }

    @Test
    public void testGuardMaxRowsPerEvaluation() {
        final Schema schema = Schema.of(List.of(
                Schema.Field.of("userId", Schema.FieldType.STRING),
                Schema.Field.of("events", Schema.FieldType.array(Schema.FieldType.element(List.of(
                        Schema.Field.of("category", Schema.FieldType.STRING),
                        Schema.Field.of("amount", Schema.FieldType.INT64)))))));
        final String sql = "SELECT e.category, e.amount FROM MyTable, UNNEST(events) AS e";
        final Query query = Query.builder()
                .withInput("MyTable", schema)
                .withSql(sql)
                .withGuard(new Query.Guard(2, 0))
                .build();
        query.setup();
        try {
            final MElement small = MElement.of(Map.of(
                    "userId", "u1",
                    "events", List.of(
                            Map.of("category", "a", "amount", 1L),
                            Map.of("category", "b", "amount", 2L))), TIMESTAMP);
            Assertions.assertEquals(2, query.execute(small, TIMESTAMP).size());

            final MElement large = MElement.of(Map.of(
                    "userId", "u1",
                    "events", List.of(
                            Map.of("category", "a", "amount", 1L),
                            Map.of("category", "b", "amount", 2L),
                            Map.of("category", "c", "amount", 3L))), TIMESTAMP);
            final IllegalStateException e = Assertions.assertThrows(IllegalStateException.class,
                    () -> query.execute(large, TIMESTAMP));
            Assertions.assertTrue(rootMessage(e).contains("query guard")
                            && rootMessage(e).contains("maxRows"),
                    "unexpected message: " + rootMessage(e));
        } finally {
            query.teardown();
        }
    }

    /** Test UDF for the timeout guard: sleeps then echoes the argument. */
    public static class SleepUdfs {
        public static long sleep(long millis) {
            try {
                Thread.sleep(millis);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return millis;
        }
    }

    @Test
    public void testGuardTimeoutPerEvaluation() {
        final Schema schema = Schema.of(List.of(
                Schema.Field.of("userId", Schema.FieldType.STRING),
                Schema.Field.of("waits", Schema.FieldType.array(Schema.FieldType.element(List.of(
                        Schema.Field.of("label", Schema.FieldType.STRING),
                        Schema.Field.of("millis", Schema.FieldType.INT64)))))));
        final String sql = "SELECT w.label, SLEEP_(w.millis) AS slept"
                + " FROM MyTable, UNNEST(waits) AS w";
        final Query query = Query.builder()
                .withInput("MyTable", schema)
                .withScalarFunction("SLEEP_", SleepUdfs.class, "sleep")
                .withSql(sql)
                .withGuard(new Query.Guard(0, 100))
                .build();
        query.setup();
        try {
            final MElement slow = MElement.of(Map.of(
                    "userId", "u1",
                    "waits", List.of(Map.of("label", "a", "millis", 400L))), TIMESTAMP);
            final IllegalStateException e = Assertions.assertThrows(IllegalStateException.class,
                    () -> query.execute(slow, TIMESTAMP));
            Assertions.assertTrue(rootMessage(e).contains("query guard")
                            && rootMessage(e).contains("timeoutMillis"),
                    "unexpected message: " + rootMessage(e));
        } finally {
            query.teardown();
        }
    }

    @Test
    public void testRepeatedExecutionWithoutSources() {
        // Plain per-element SQL (no sources).
        final Schema schema = Schema.of(List.of(
                Schema.Field.of("userId", Schema.FieldType.STRING),
                Schema.Field.of("events", Schema.FieldType.array(Schema.FieldType.element(List.of(
                        Schema.Field.of("category", Schema.FieldType.STRING),
                        Schema.Field.of("amount", Schema.FieldType.INT64)))))));
        final String sql = """
                SELECT userId, COUNT(*) AS cnt, SUM(e.amount) AS total
                FROM MyTable, UNNEST(events) AS e
                GROUP BY userId
                """;
        final Query query = Query.of("MyTable", schema, sql);
        query.setup();
        try {
            for (long i = 1; i <= 3; i++) {
                final MElement input = MElement.of(Map.of(
                        "userId", "u" + i,
                        "events", List.of(
                                Map.of("category", "a", "amount", i),
                                Map.of("category", "b", "amount", i * 10))), TIMESTAMP);
                final List<MElement> outputs =
                        query.execute(Map.of("MyTable", List.of(input)), TIMESTAMP);
                Assertions.assertEquals(1, outputs.size());
                Assertions.assertEquals(2L, outputs.getFirst().getAsLong("cnt"));
                Assertions.assertEquals(i + i * 10, outputs.getFirst().getAsLong("total"));
            }

            // An element whose per-element collection is empty yields zero rows.
            final MElement empty = MElement.of(Map.of(
                    "userId", "u0",
                    "events", List.of()), TIMESTAMP);
            Assertions.assertTrue(
                    query.execute(Map.of("MyTable", List.of(empty)), TIMESTAMP).isEmpty());
        } finally {
            query.teardown();
        }
    }

    @Test
    public void testLeftJoinLateralOverInputArray() {
        // A correlated LATERAL block over the input row's own array (no lookup
        // sources): decorrelated by the standard program; LEFT ... ON TRUE keeps
        // the input row even when the array is empty.
        final Schema schema = Schema.of(List.of(
                Schema.Field.of("userId", Schema.FieldType.STRING),
                Schema.Field.of("events", Schema.FieldType.array(Schema.FieldType.element(List.of(
                        Schema.Field.of("category", Schema.FieldType.STRING),
                        Schema.Field.of("amount", Schema.FieldType.INT64)))))));
        final String sql = """
                SELECT t.userId, s.total
                FROM MyTable AS t
                LEFT JOIN LATERAL (
                  SELECT SUM(e.amount) AS total FROM UNNEST(t.events) AS e
                ) AS s ON TRUE
                """;
        final Query query = Query.of("MyTable", schema, sql);
        query.setup();
        try {
            final MElement input = MElement.of(Map.of(
                    "userId", "u1",
                    "events", List.of(
                            Map.of("category", "a", "amount", 1L),
                            Map.of("category", "b", "amount", 10L))), TIMESTAMP);
            final List<MElement> outputs =
                    query.execute(Map.of("MyTable", List.of(input)), TIMESTAMP);
            Assertions.assertEquals(1, outputs.size());
            Assertions.assertEquals("u1", outputs.getFirst().getAsString("userId"));
            Assertions.assertEquals(11L, outputs.getFirst().getAsLong("total"));

            final MElement empty = MElement.of(Map.of(
                    "userId", "u0",
                    "events", List.of()), TIMESTAMP);
            final List<MElement> emptyOutputs =
                    query.execute(Map.of("MyTable", List.of(empty)), TIMESTAMP);
            Assertions.assertEquals(1, emptyOutputs.size());
            Assertions.assertEquals("u0", emptyOutputs.getFirst().getAsString("userId"));
            Assertions.assertNull(emptyOutputs.getFirst().getPrimitiveValue("total"));
        } finally {
            query.teardown();
        }
    }

    @Test
    public void testJoinOfMultipleInputTables() {
        // Two in-memory input tables (Query.of(Map, sql)) joined in SQL, fed
        // AVRO-backed elements, with a CTE over an UNNEST aggregate.
        final List<Schema.Field> mainFields = List.of(
                Schema.Field.of("stringField", Schema.FieldType.STRING),
                Schema.Field.of("nestedField", Schema.FieldType.array(Schema.FieldType.element(List.of(
                        Schema.Field.of("sField", Schema.FieldType.STRING),
                        Schema.Field.of("lField", Schema.FieldType.INT64))))));
        final List<Schema.Field> subFields = List.of(
                Schema.Field.of("stringField", Schema.FieldType.STRING),
                Schema.Field.of("llField", Schema.FieldType.INT64),
                Schema.Field.of("ddField", Schema.FieldType.FLOAT64));
        final String sql = """
                WITH Source AS (
                  SELECT stringField, SUM(nn.lField) AS l
                  FROM TestTable, UNNEST(nestedField) AS nn
                  GROUP BY stringField
                )
                SELECT
                  Source.stringField,
                  Source.l,
                  CAST(SubTestTable.llField AS VARCHAR) AS ss,
                  SubTestTable.ddField
                FROM Source
                LEFT JOIN SubTestTable
                ON Source.stringField = SubTestTable.stringField
                """;
        final Query query = Query.of(Map.of(
                "TestTable", Schema.of(mainFields),
                "SubTestTable", Schema.of(subFields)), sql);
        final Schema outputSchema = query.getOutputSchema();
        Assertions.assertEquals(Schema.Type.int64, outputSchema.getField("l").getFieldType().getType());
        Assertions.assertEquals(Schema.Type.string, outputSchema.getField("ss").getFieldType().getType());

        final MElement main = MElement.of(Map.of(
                "stringField", "a",
                "nestedField", List.of(
                        Map.of("sField", "a", "lField", 1L),
                        Map.of("sField", "a", "lField", 2L),
                        Map.of("sField", "a", "lField", 3L))), TIMESTAMP);
        final MElement sub = MElement.of(Map.of(
                "stringField", "a",
                "llField", 1L,
                "ddField", 10D), TIMESTAMP);
        final MElement mainAvro = main.convert(Schema.of(
                ElementToAvroConverter.convertSchema(mainFields)), DataType.AVRO);
        final MElement subAvro = sub.convert(Schema.of(
                ElementToAvroConverter.convertSchema(subFields)), DataType.AVRO);

        query.setup();
        try {
            final List<MElement> outputs = query.execute(Map.of(
                    "TestTable", List.of(mainAvro),
                    "SubTestTable", List.of(subAvro)), TIMESTAMP);
            Assertions.assertEquals(1, outputs.size());
            final MElement output = outputs.getFirst();
            Assertions.assertEquals("a", output.getAsString("stringField"));
            Assertions.assertEquals(6L, output.getAsLong("l"));
            Assertions.assertEquals("1", output.getAsString("ss"));
            Assertions.assertEquals(10D, output.getAsDouble("ddField"));
        } finally {
            query.teardown();
        }
    }

    private static String rootMessage(final Throwable e) {
        Throwable t = e;
        while (t.getCause() != null && t.getCause() != t) {
            t = t.getCause();
        }
        return String.valueOf(t.getMessage());
    }

    /** Host of a scalar UDF (public static overloads become SQL overloads). */
    public static class TestUdfs {

        public static long scale(long value, long factor) {
            return value * factor;
        }

        public static double scale(double value, long factor) {
            return value * factor;
        }
    }

    /** Aggregate UDF following Calcite's accumulator convention. */
    public static class SumOfSquares {

        public long init() {
            return 0L;
        }

        public long add(long accumulator, long value) {
            return accumulator + value * value;
        }

        public long merge(long a, long b) {
            return a + b;
        }

        public long result(long accumulator) {
            return accumulator;
        }
    }

    @Test
    public void testScalarUdf() {
        final Query query = Query.builder()
                .withInput("INPUT", inputSchema())
                .withScalarFunction("SCALE_", TestUdfs.class, "scale")
                .withSql("SELECT userId, SCALE_(qty, 10) AS scaled FROM INPUT")
                .build();
        query.setup();
        try {
            final List<MElement> outputs = query.execute(
                    List.of(MElement.of(Map.of("userId", 1L, "qty", 3L), TIMESTAMP)), TIMESTAMP);
            Assertions.assertEquals(1, outputs.size());
            Assertions.assertEquals(30L, outputs.getFirst().getAsLong("scaled"));
        } finally {
            query.teardown();
        }
    }

    @Test
    public void testAggregateUdf() {
        final Schema schema = Schema.of(List.of(
                Schema.Field.of("userId", Schema.FieldType.STRING),
                Schema.Field.of("events", Schema.FieldType.array(Schema.FieldType.element(List.of(
                        Schema.Field.of("category", Schema.FieldType.STRING),
                        Schema.Field.of("amount", Schema.FieldType.INT64)))))));
        final Query query = Query.builder()
                .withInput("MyTable", schema)
                .withAggregateFunction("SUM_OF_SQUARES", SumOfSquares.class)
                .withSql("""
                        SELECT userId, SUM_OF_SQUARES(e.amount) AS ss
                        FROM MyTable, UNNEST(events) AS e
                        GROUP BY userId
                        """)
                .build();
        query.setup();
        try {
            final MElement input = MElement.of(Map.of(
                    "userId", "u1",
                    "events", List.of(
                            Map.of("category", "a", "amount", 2L),
                            Map.of("category", "b", "amount", 3L))), TIMESTAMP);
            final List<MElement> outputs =
                    query.execute(Map.of("MyTable", List.of(input)), TIMESTAMP);
            Assertions.assertEquals(1, outputs.size());
            Assertions.assertEquals(13L, outputs.getFirst().getAsLong("ss")); // 4 + 9
        } finally {
            query.teardown();
        }
    }

    @Test
    public void testStandardFunctionSurface() {
        // Smoke test over representative functions from each documented
        // category (string / numeric / datetime / conditional / array / cast).
        final Query query = Query.builder()
                .withInput("INPUT", inputSchema())
                .withSql("""
                        SELECT
                          SUBSTR('hello', 2, 3) AS s1,
                          REGEXP_REPLACE('a1b2', '[0-9]', '') AS s2,
                          STARTS_WITH('abc', 'ab') AS b1,
                          POWER(2, 10) AS n1,
                          MOD(10, 3) AS n2,
                          SAFE_DIVIDE(1.0, 0.0) AS n3,
                          IF(1 > 0, 'y', 'n') AS c1,
                          IFNULL(CAST(NULL AS VARCHAR), 'x') AS c2,
                          GREATEST(1, 5, 3) AS c3,
                          UNIX_MILLIS(TIMESTAMP_MILLIS(1234)) AS t1,
                          ARRAY_LENGTH(ARRAY[1, 2, 3]) AS a1,
                          ARRAY_TO_STRING(ARRAY['a', 'b'], '-') AS a2,
                          SAFE_CAST('x' AS INTEGER) AS v1
                        FROM INPUT
                        """)
                .build();
        query.setup();
        try {
            final List<MElement> outputs = query.execute(
                    List.of(MElement.of(Map.of("userId", 1L, "qty", 1L), TIMESTAMP)), TIMESTAMP);
            final MElement output = outputs.getFirst();
            Assertions.assertEquals("ell", output.getAsString("s1"));
            Assertions.assertEquals("ab", output.getAsString("s2"));
            Assertions.assertEquals(true, output.getPrimitiveValue("b1"));
            Assertions.assertEquals(1024.0d, output.getAsDouble("n1"), 1e-9);
            Assertions.assertEquals(1L, output.getAsLong("n2"));
            Assertions.assertNull(output.getPrimitiveValue("n3"));
            Assertions.assertEquals("y", output.getAsString("c1"));
            Assertions.assertEquals("x", output.getAsString("c2"));
            Assertions.assertEquals(5L, output.getAsLong("c3"));
            Assertions.assertEquals(1234L, output.getAsLong("t1"));
            Assertions.assertEquals(3, ((Number) output.getPrimitiveValue("a1")).intValue());
            Assertions.assertEquals("a-b", output.getAsString("a2"));
            Assertions.assertNull(output.getPrimitiveValue("v1"));
        } finally {
            query.teardown();
        }
    }

    @Test
    public void testLiteralsOfDifferentLengthsAreNotPadded() {
        // Character literals of different lengths in the branches of a CASE or a UNION make
        // a varying type: the shorter value is not padded with spaces to the longest.
        final Query branches = Query.of("INPUT", inputSchema(), """
                SELECT
                  CASE WHEN i.qty > 0 THEN 'x' ELSE 'xyz' END AS c,
                  CONCAT('[', IF(i.qty > 0, 'x', 'xyz'), ']') AS f,
                  COALESCE(CAST(NULL AS VARCHAR), 'x', 'xyz') AS n
                FROM INPUT AS i
                """);
        final Query union = Query.of("INPUT", inputSchema(), """
                SELECT '\u99ac\u9023' AS kind, i.qty FROM INPUT AS i
                UNION ALL
                SELECT '\u30ef\u30a4\u30c9' AS kind, i.qty FROM INPUT AS i
                """);
        final MElement input = MElement.of(Map.of("userId", 1L, "qty", 1L), TIMESTAMP);
        branches.setup();
        union.setup();
        try {
            final MElement output = branches.execute(List.of(input), TIMESTAMP).getFirst();
            Assertions.assertEquals("x", output.getAsString("c"));
            Assertions.assertEquals("[x]", output.getAsString("f"));
            Assertions.assertEquals("x", output.getAsString("n"));

            Assertions.assertEquals(List.of("\u99ac\u9023", "\u30ef\u30a4\u30c9"),
                    union.execute(List.of(input), TIMESTAMP).stream().map(o -> o.getAsString("kind")).toList());
        } finally {
            branches.teardown();
            union.teardown();
        }
    }

    @Test
    public void testBuiltinCurrentDateFunction() {
        // CURRENT_DATE_ is registered by default.
        final Query query = Query.builder()
                .withInput("INPUT", inputSchema())
                .withSql("SELECT userId, CURRENT_DATE_('Asia/Tokyo') AS today FROM INPUT")
                .build();
        Assertions.assertEquals(Schema.Type.date,
                query.getOutputSchema().getField("today").getFieldType().getType());
        query.setup();
        try {
            final long before = java.time.LocalDate.now(
                    java.time.ZoneId.of("Asia/Tokyo")).toEpochDay();
            final List<MElement> outputs = query.execute(
                    List.of(MElement.of(Map.of("userId", 1L, "qty", 1L), TIMESTAMP)), TIMESTAMP);
            final long after = java.time.LocalDate.now(
                    java.time.ZoneId.of("Asia/Tokyo")).toEpochDay();
            final int today = (Integer) outputs.getFirst().getPrimitiveValue("today");
            Assertions.assertTrue(today >= before && today <= after,
                    "unexpected epoch day: " + today);
        } finally {
            query.teardown();
        }
    }

    @Test
    public void testBuiltinDivFunction() {
        // DIV is BigQuery's integer division; the Calcite BigQuery library does not ship it.
        final Query query = Query.builder()
                .withInput("INPUT", inputSchema())
                .withSql("""
                        SELECT
                          DIV(qty, 1000) AS d1,
                          DIV(-7, 2) AS d2,
                          DIV(qty, CAST(NULL AS BIGINT)) AS d3,
                          qty / 1000 AS d4
                        FROM INPUT
                        """)
                .build();
        Assertions.assertEquals(Schema.Type.int64,
                query.getOutputSchema().getField("d1").getFieldType().getType());
        query.setup();
        try {
            final List<MElement> outputs = query.execute(
                    List.of(MElement.of(Map.of("userId", 1L, "qty", 1489L), TIMESTAMP)), TIMESTAMP);
            final MElement output = outputs.getFirst();
            Assertions.assertEquals(1L, output.getAsLong("d1"));
            // truncated toward zero, as in BigQuery
            Assertions.assertEquals(-3L, output.getAsLong("d2"));
            Assertions.assertNull(output.getPrimitiveValue("d3"));
            // `/` between integers is an integer division too (unlike BigQuery)
            Assertions.assertEquals(1L, output.getAsLong("d4"));
        } finally {
            query.teardown();
        }
    }

    @Test
    public void testBuiltinDivFunctionIntegerArguments() {
        // An INTEGER argument (an int32 column, MOD / CHAR_LENGTH results) is not cast to BIGINT
        // by Calcite: DIV must take it as it comes.
        final Schema schema = Schema.of(List.of(
                Schema.Field.of("qty", Schema.FieldType.INT64),
                Schema.Field.of("n32", Schema.FieldType.INT32.withNullable(true)),
                Schema.Field.of("name", Schema.FieldType.STRING)));
        final Query query = Query.builder()
                .withInput("INPUT", schema)
                .withSql("""
                        SELECT
                          DIV(n32, 2) AS d1,
                          DIV(qty, n32) AS d2,
                          DIV(MOD(qty, 100), 10) AS d3,
                          DIV(CHAR_LENGTH(name), 2) AS d4,
                          DIV(qty, NULL) AS d5
                        FROM INPUT
                        """)
                .build();
        for(final String field : List.of("d1", "d2", "d3", "d4", "d5")) {
            Assertions.assertEquals(Schema.Type.int64,
                    query.getOutputSchema().getField(field).getFieldType().getType());
        }
        query.setup();
        try {
            final MElement output = query.execute(
                    List.of(MElement.of(Map.of("qty", 1489L, "n32", 7, "name", "abcde"), TIMESTAMP)),
                    TIMESTAMP).getFirst();
            Assertions.assertEquals(3L, output.getAsLong("d1"));
            Assertions.assertEquals(212L, output.getAsLong("d2"));
            Assertions.assertEquals(8L, output.getAsLong("d3"));
            Assertions.assertEquals(2L, output.getAsLong("d4"));
            Assertions.assertNull(output.getPrimitiveValue("d5"));

            // a NULL int32 argument yields NULL
            final Map<String, Object> values = new HashMap<>();
            values.put("qty", 1489L);
            values.put("n32", null);
            values.put("name", "abcde");
            final MElement nullOutput = query.execute(
                    List.of(MElement.of(values, TIMESTAMP)), TIMESTAMP).getFirst();
            Assertions.assertNull(nullOutput.getPrimitiveValue("d1"));
            Assertions.assertNull(nullOutput.getPrimitiveValue("d2"));
        } finally {
            query.teardown();
        }
    }

    @Test
    public void testBuiltinDivFunctionErrors() {
        // division by zero, the int64 overflow and a non-integer argument (which must not be
        // truncated to an integer before dividing) are errors
        final Map<String, String> expectedMessages = new LinkedHashMap<>();
        expectedMessages.put("DIV(qty, 0)", "DIV: division by zero");
        expectedMessages.put("DIV(-9223372036854775807 - userId, -1)", "DIV: int64 overflow");
        expectedMessages.put("DIV(qty, 2.5)", "DIV divisor must be an integer");
        expectedMessages.put("DIV(qty, 25e-1)", "DIV divisor must be an integer");
        expectedMessages.put("DIV('10', qty)", "DIV dividend must be an integer");
        for(final Map.Entry<String, String> entry : expectedMessages.entrySet()) {
            final Query query = Query.builder()
                    .withInput("INPUT", inputSchema())
                    .withSql("SELECT " + entry.getKey() + " AS d FROM INPUT")
                    .build();
            query.setup();
            try {
                final RuntimeException e = Assertions.assertThrows(RuntimeException.class,
                        () -> query.execute(
                                List.of(MElement.of(Map.of("userId", 1L, "qty", 9L), TIMESTAMP)), TIMESTAMP),
                        entry.getKey());
                Throwable root = e;
                while(root.getCause() != null) {
                    root = root.getCause();
                }
                Assertions.assertTrue(String.valueOf(root.getMessage()).contains(entry.getValue()),
                        entry.getKey() + ": unexpected message: " + root.getMessage());
            } finally {
                query.teardown();
            }
        }
    }

    @Test
    public void testLookupThroughDerivedAndWithTables() {
        // A lookup table reached through a subquery in FROM or a WITH table is still joined by
        // key: the projections over the scan are merged by the planner (the SQL-to-rel
        // converter itself does not merge projections, see Query.plan).
        for (final String sql : List.of(
                "SELECT i.userId AS userId, u.name AS name FROM INPUT AS i JOIN (SELECT userId, name FROM mem.users) AS u ON u.userId = i.userId",
                "SELECT i.userId AS userId, u.nm AS name FROM INPUT AS i JOIN (SELECT userId AS uid, name AS nm FROM mem.users) AS u ON u.uid = i.userId",
                "SELECT i.userId AS userId, u.nm AS name FROM INPUT AS i JOIN (SELECT t.uid, t.nm FROM (SELECT userId AS uid, name AS nm, price FROM mem.users) AS t) AS u ON u.uid = i.userId",
                "SELECT i.userId AS userId, u.name AS name FROM INPUT AS i JOIN (SELECT * FROM mem.users) AS u ON u.userId = i.userId",
                "WITH u AS (SELECT userId, name FROM mem.users) SELECT i.userId AS userId, u.name AS name FROM INPUT AS i JOIN u ON u.userId = i.userId",
                "WITH a AS (SELECT * FROM mem.users), u AS (SELECT userId, name FROM a) SELECT i.userId AS userId, u.name AS name FROM INPUT AS i JOIN u ON u.userId = i.userId",
                "SELECT a.uid AS userId, u.nm AS name FROM (SELECT userId AS uid FROM INPUT WHERE qty > 0) AS a JOIN (SELECT userId AS uid, name AS nm FROM mem.users) AS u ON u.uid = a.uid",
                // the join inside a WITH table, projected twice above it
                "WITH j AS (SELECT i.userId, u.name AS nm, u.price AS price FROM INPUT AS i JOIN mem.users AS u ON u.userId = i.userId), k AS (SELECT userId, nm, price * 2 AS p2 FROM j) SELECT userId, nm AS name FROM k WHERE p2 > 0",
                // a correlated LATERAL block with nested subqueries
                "SELECT i.userId AS userId, s.nm AS name FROM INPUT AS i JOIN LATERAL (SELECT t.nm FROM (SELECT u.name AS nm, u.price AS p FROM mem.users AS u WHERE u.userId = i.userId) AS t ORDER BY t.p DESC LIMIT 1) AS s ON TRUE")) {
            final MemoryLookupSource source = usersSource();
            final Query query = Query.builder()
                    .withInput("INPUT", inputSchema())
                    .withSource(source)
                    .withSql(sql)
                    .build();
            query.setup();
            try {
                final List<MElement> outputs = query.execute(List.of(
                        MElement.of(Map.of("userId", 1L, "qty", 2L), TIMESTAMP),
                        MElement.of(Map.of("userId", 3L, "qty", 5L), TIMESTAMP)), TIMESTAMP);
                Assertions.assertEquals(1, outputs.size(), sql);
                Assertions.assertEquals(1L, outputs.getFirst().getAsLong("userId"), sql);
                Assertions.assertEquals("alice", outputs.getFirst().getAsString("name"), sql);
                Assertions.assertEquals(1, source.lookupCount, sql);
            } finally {
                query.teardown();
            }
        }
    }

    @Test
    public void testArraySubqueryOverWithTableOfLookupJoin() {
        // An ARRAY subquery over an array column of a lookup table: the lookup join (plain or
        // a LATERAL block) goes in a WITH table, the subquery over that table.
        final Schema schema = Schema.of(List.of(
                Schema.Field.of("userId", Schema.FieldType.INT64),
                Schema.Field.of("name", Schema.FieldType.STRING),
                Schema.Field.of("laps", Schema.FieldType.array(Schema.FieldType.INT64))));
        for (final String sql : List.of(
                """
                WITH t AS (
                  SELECT i.userId, u.name AS name, u.laps AS laps
                  FROM INPUT AS i JOIN mem.users AS u ON u.userId = i.userId)
                SELECT t.userId, t.name, ARRAY(SELECT l * 2 FROM UNNEST(t.laps) AS l) AS laps2 FROM t
                """,
                """
                WITH t AS (
                  SELECT i.userId, s.name AS name, s.laps AS laps
                  FROM INPUT AS i
                  JOIN LATERAL (SELECT u.name AS name, u.laps AS laps FROM mem.users AS u WHERE u.userId = i.userId) AS s ON TRUE)
                SELECT t.userId, t.name, ARRAY(SELECT l * 2 FROM UNNEST(t.laps) AS l) AS laps2 FROM t
                """)) {
            final MemoryLookupSource source = new MemoryLookupSource("mem")
                    .withTable("users", schema,
                            List.of(LookupKey.primaryKey(List.of("userId"))),
                            List.of(
                                    new Object[]{1L, "alice", List.of(10L, 20L)},
                                    new Object[]{2L, "bob", List.of(30L)}));
            final Query query = Query.builder()
                    .withInput("INPUT", inputSchema())
                    .withSource(source)
                    .withSql(sql)
                    .build();
            query.setup();
            try {
                final List<MElement> outputs = query.execute(List.of(
                        MElement.of(Map.of("userId", 1L, "qty", 2L), TIMESTAMP),
                        MElement.of(Map.of("userId", 3L, "qty", 5L), TIMESTAMP)), TIMESTAMP);
                Assertions.assertEquals(
                        List.of(Map.of("userId", 1L, "name", "alice", "laps2", List.of(20L, 40L))),
                        outputs.stream().map(MElement::asPrimitiveMap).toList(), sql);
                Assertions.assertEquals(1, source.lookupCount, sql);
            } finally {
                query.teardown();
            }
        }
    }

}
