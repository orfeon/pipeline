package com.mercari.solution.util.pipeline.udf;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.TypeAdapter;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.adapter.enumerable.CallImplementor;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.adapter.enumerable.NullPolicy;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.adapter.enumerable.ReflectiveCallNotNullImplementor;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.adapter.enumerable.RexImpTable;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.linq4j.tree.Types;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rel.type.RelDataType;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.schema.Function;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.schema.FunctionParameter;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.schema.ImplementableFunction;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.schema.ScalarFunction;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.type.SqlTypeName;

import java.io.StringReader;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

/**
 * {@code JSON_TO_MAP} / {@code JSON_ENTRIES} — the members of a JSON object as a
 * type that {@code UNNEST} takes, always registered as built-ins. The standard
 * JSON functions return text only ({@code JSON_KEYS} is the text of an array),
 * so a JSON object whose keys are data could not be turned into rows:
 *
 * <pre>{@code
 * SELECT i.raceId, m.k AS pair, CAST(m.v AS DOUBLE) AS odds
 * FROM INPUT AS i CROSS JOIN UNNEST(JSON_TO_MAP(i.odds)) AS m(k, v)
 * }</pre>
 *
 * <ul>
 *   <li>{@code JSON_TO_MAP(json)} returns {@code MAP<VARCHAR, VARCHAR>}; of a
 *       repeated key the last value is kept.</li>
 *   <li>{@code JSON_ENTRIES(json)} returns
 *       {@code ARRAY<ROW(key VARCHAR, val VARCHAR)>} in document order, repeated
 *       keys included ({@code val}, not {@code value}, which is a reserved
 *       word).</li>
 * </ul>
 *
 * <p>The text is read once, whatever the number of members. A value is its
 * text: a string without its quotes, a number as it is written ({@code 1.40}
 * stays {@code "1.40"}), {@code true} / {@code false}, a nested object or array
 * as compact JSON text, and JSON {@code null} as SQL NULL.
 *
 * <p>The result is <em>empty</em>, not NULL, when the argument is NULL, is not a
 * JSON object, or is not valid JSON — as the {@code SEQ_*} functions answer an
 * empty array — so that {@code UNNEST} yields no row: the enumerable runtime
 * fails with a {@code NullPointerException} on the {@code UNNEST} of a NULL map.
 * Tell the cases apart with {@code x IS JSON OBJECT} where it matters.
 */
public class JsonFunctions {

    /**
     * Reads a nested object / array. Not {@code JsonParser.parseReader}: that one switches
     * the reader to lenient for the value, so text that is not JSON ({@code {"a": {b: 1}}})
     * would be accepted inside a value while it is refused at the top level.
     */
    private static final TypeAdapter<JsonElement> ELEMENT = new Gson().getAdapter(JsonElement.class);

    private JsonFunctions() {
    }

    /** The reflective evaluation target of {@code JSON_TO_MAP}. */
    public static Map jsonToMap(final String json) {
        final Map<String, String> map = new LinkedHashMap<>();
        return read(json, map::put) ? map : Map.of();
    }

    /** The reflective evaluation target of {@code JSON_ENTRIES}: rows are {@code Object[]{key, val}}. */
    public static List jsonEntries(final String json) {
        final List<Object[]> entries = new ArrayList<>();
        return read(json, (key, value) -> entries.add(new Object[]{key, value})) ? entries : List.of();
    }

    /** Passes the members of the JSON object to {@code consumer}; false when the text is not a JSON object. */
    private static boolean read(final String json, final BiConsumer<String, String> consumer) {
        if (json == null) {
            return false;
        }
        try (final JsonReader reader = new JsonReader(new StringReader(json))) {
            if (reader.peek() != JsonToken.BEGIN_OBJECT) {
                return false;
            }
            reader.beginObject();
            while (reader.hasNext()) {
                final String name = reader.nextName();
                final String value;
                switch (reader.peek()) {
                    case NULL -> {
                        reader.nextNull();
                        value = null;
                    }
                    // nextString answers a number as it is written
                    case STRING, NUMBER -> value = reader.nextString();
                    case BOOLEAN -> value = String.valueOf(reader.nextBoolean());
                    default -> value = ELEMENT.read(reader).toString();
                }
                consumer.accept(name, value);
            }
            reader.endObject();
            // anything after the object makes the text invalid
            return reader.peek() == JsonToken.END_DOCUMENT;
        } catch (final Exception e) {
            // IOException / MalformedJsonException, and the runtime exceptions of a broken nested value
            return false;
        }
    }

    /**
     * The Calcite function objects. Hand-built (not {@code ScalarFunctionImpl}) because
     * the return types cannot be derived from the reflective {@code Map} / {@code List}.
     */
    static List<Map.Entry<String, Function>> builtIns() {
        return List.of(
                Map.entry("JSON_TO_MAP", new JsonFunction("jsonToMap", true)),
                Map.entry("JSON_ENTRIES", new JsonFunction("jsonEntries", false)));
    }

    private static final class JsonFunction implements ScalarFunction, ImplementableFunction {

        private final Method method;
        private final boolean map;

        private JsonFunction(final String methodName, final boolean map) {
            this.method = Types.lookupMethod(JsonFunctions.class, methodName, String.class);
            this.map = map;
        }

        @Override
        public RelDataType getReturnType(final RelDataTypeFactory typeFactory) {
            final RelDataType key = typeFactory.createSqlType(SqlTypeName.VARCHAR);
            final RelDataType value = typeFactory.createTypeWithNullability(key, true);
            final RelDataType type = map
                    ? typeFactory.createMapType(key, value)
                    : typeFactory.createArrayType(
                            typeFactory.createStructType(List.of(key, value), List.of("key", "val")), -1L);
            return typeFactory.createTypeWithNullability(type, true);
        }

        @Override
        public List<FunctionParameter> getParameters() {
            return List.of(new FunctionParameter() {
                @Override
                public int getOrdinal() {
                    return 0;
                }

                @Override
                public String getName() {
                    return "json";
                }

                @Override
                public RelDataType getType(final RelDataTypeFactory typeFactory) {
                    return typeFactory.createTypeWithNullability(
                            typeFactory.createSqlType(SqlTypeName.VARCHAR), true);
                }

                @Override
                public boolean isOptional() {
                    return false;
                }
            });
        }

        @Override
        public CallImplementor getImplementor() {
            return RexImpTable.createImplementor(
                    new ReflectiveCallNotNullImplementor(method), NullPolicy.NONE, false);
        }
    }
}
