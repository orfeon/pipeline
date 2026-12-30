package com.mercari.solution.util.schema;

import com.google.bigtable.v2.Cell;
import com.google.bigtable.v2.Column;
import com.google.bigtable.v2.Family;
import com.google.bigtable.v2.Mutation;
import com.google.bigtable.v2.Row;
import com.google.cloud.ByteArray;
import com.google.cloud.bigtable.data.v2.models.ChangeStreamMutation;
import com.google.cloud.bigtable.data.v2.models.ChangeStreamMutationFactory;
import com.google.cloud.bigtable.data.v2.models.DeleteCells;
import com.google.cloud.bigtable.data.v2.models.DeleteFamily;
import com.google.cloud.bigtable.data.v2.models.Range;
import com.google.cloud.bigtable.data.v2.models.RowCell;
import com.google.cloud.bigtable.data.v2.models.SetCell;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.google.gson.reflect.TypeToken;
import com.google.protobuf.ByteString;
import com.mercari.solution.module.DataType;
import com.mercari.solution.module.MElement;
import com.mercari.solution.module.Schema;
import com.mercari.solution.util.DateTimeUtil;
import com.mercari.solution.util.schema.converter.AvroToJsonConverter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.beam.sdk.values.KV;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class BigtableSchemaUtilTest {

    public static class Parameters {
        public String text;
        public List<BigtableSchemaUtil.ColumnFamilyProperties> columns;
    }

    @Test
    public void testCreateSchema() {



        final String config = """
                {
                  "text": "okok",
                  "columns": [
                    {
                      "family": "a",
                      "qualifiers": [
                        { "name": "f1", "field": "field1", "type": "element", "format": "avro", "fields" :[
                          { "name": "childField1", "type": "string" }
                        ] }
                      ],
                      "format": "bytes"
                    }
                  ]
                }
                """;

        final Parameters parameters = new GsonBuilder().create().fromJson(config, Parameters.class);
        parameters.columns.forEach(BigtableSchemaUtil.ColumnFamilyProperties::setupSource);
        final Schema schema = BigtableSchemaUtil.createSchema(parameters.columns);
        Assertions.assertTrue(schema.hasField("field1"));
        Assertions.assertEquals(Schema.Type.element, schema.getField("field1").getFieldType().getType());
        final Schema childSchema = schema.getField("field1").getFieldType().getElementSchema();
        Assertions.assertTrue(childSchema.hasField("childField1"));
    }

    @Test
    public void testByteStringBytes() {
        ByteString byteString = BigtableSchemaUtil.toByteString("abc");
        Object value = BigtableSchemaUtil.toPrimitiveValueFromBytes(Schema.FieldType.STRING, byteString);
        Assertions.assertEquals("abc", value);
    }

    private static List<BigtableSchemaUtil.ColumnFamilyProperties> parseFamilies(final String json) {
        return new GsonBuilder().create()
                .fromJson(json, new TypeToken<List<BigtableSchemaUtil.ColumnFamilyProperties>>(){}.getType());
    }

    @Test
    public void testFormatAndCellTypeCascade() {
        // Characterization for docs/design/schema-redesign.md P4: the per-cell decode format
        // cascades top-level default -> family -> qualifier, and cellType cascades per family.
        final List<BigtableSchemaUtil.ColumnFamilyProperties> families = parseFamilies("""
                [
                  { "family": "f1",
                    "qualifiers": [
                      { "name": "qDefault", "field": "fieldDefault", "type": "long" },
                      { "name": "qText", "field": "fieldText", "type": "long", "format": "text" }
                    ]
                  },
                  { "family": "f2", "format": "text", "cellType": "all",
                    "qualifiers": [
                      { "name": "qInherit", "field": "fieldInherit", "type": "long" },
                      { "name": "qBytes", "field": "fieldBytes", "type": "long", "format": "bytes" }
                    ]
                  }
                ]
                """);
        for (final BigtableSchemaUtil.ColumnFamilyProperties family : families) {
            // same top-level defaults as BigtableSource.Parameters.setDefaults
            family.setDefaults(BigtableSchemaUtil.Format.bytes, BigtableSchemaUtil.CellType.last);
            family.setupSource();
        }

        final Row row = Row.newBuilder()
                .setKey(ByteString.copyFromUtf8("key1"))
                .addFamilies(Family.newBuilder()
                        .setName("f1")
                        .addColumns(Column.newBuilder()
                                .setQualifier(ByteString.copyFromUtf8("qDefault"))
                                .addCells(Cell.newBuilder().setTimestampMicros(2000L).setValue(ByteString.copyFrom(Bytes.toBytes(42L))))
                                .addCells(Cell.newBuilder().setTimestampMicros(1000L).setValue(ByteString.copyFrom(Bytes.toBytes(41L)))))
                        .addColumns(Column.newBuilder()
                                .setQualifier(ByteString.copyFromUtf8("qText"))
                                .addCells(Cell.newBuilder().setTimestampMicros(2000L).setValue(ByteString.copyFromUtf8("42")))))
                .addFamilies(Family.newBuilder()
                        .setName("f2")
                        .addColumns(Column.newBuilder()
                                .setQualifier(ByteString.copyFromUtf8("qInherit"))
                                .addCells(Cell.newBuilder().setTimestampMicros(2000L).setValue(ByteString.copyFromUtf8("7")))
                                .addCells(Cell.newBuilder().setTimestampMicros(1000L).setValue(ByteString.copyFromUtf8("8"))))
                        .addColumns(Column.newBuilder()
                                .setQualifier(ByteString.copyFromUtf8("qBytes"))
                                .addCells(Cell.newBuilder().setTimestampMicros(2000L).setValue(ByteString.copyFrom(Bytes.toBytes(9L))))))
                .build();

        final Map<String, Object> values = BigtableSchemaUtil.toPrimitiveValues(row, BigtableSchemaUtil.toMap(families));

        // top-level default format (bytes) cascades to qualifiers without their own format;
        // cellType last picks the first cell in the column's cell list
        Assertions.assertEquals(42L, values.get("fieldDefault"));
        // qualifier-level format overrides the top-level default
        Assertions.assertEquals(42L, values.get("fieldText"));
        // family-level format cascades to its qualifiers; family-level cellType all returns every cell
        Assertions.assertEquals(List.of(7L, 8L), values.get("fieldInherit"));
        // qualifier-level format overrides the family-level one
        Assertions.assertEquals(List.of(9L), values.get("fieldBytes"));
    }

    @Test
    public void testCellEncodingAliasCascade() {
        // Phase 4: encoding.format is the new spelling of the legacy format key,
        // at every cascade level (family and qualifier here; top-level is module-side)
        final List<BigtableSchemaUtil.ColumnFamilyProperties> families = parseFamilies("""
                [
                  { "family": "f1", "encoding": { "format": "text" },
                    "qualifiers": [
                      { "name": "qInherit", "field": "fieldInherit", "type": "long" },
                      { "name": "qOverride", "field": "fieldOverride", "type": "long", "encoding": { "format": "bytes" } }
                    ]
                  }
                ]
                """);
        for (final BigtableSchemaUtil.ColumnFamilyProperties family : families) {
            Assertions.assertTrue(family.validate(0).isEmpty());
            family.setDefaults(BigtableSchemaUtil.Format.bytes, BigtableSchemaUtil.CellType.last);
            family.setupSource();
        }

        final Row row = Row.newBuilder()
                .setKey(ByteString.copyFromUtf8("key1"))
                .addFamilies(Family.newBuilder()
                        .setName("f1")
                        .addColumns(Column.newBuilder()
                                .setQualifier(ByteString.copyFromUtf8("qInherit"))
                                .addCells(Cell.newBuilder().setTimestampMicros(2000L).setValue(ByteString.copyFromUtf8("7"))))
                        .addColumns(Column.newBuilder()
                                .setQualifier(ByteString.copyFromUtf8("qOverride"))
                                .addCells(Cell.newBuilder().setTimestampMicros(2000L).setValue(ByteString.copyFrom(Bytes.toBytes(9L))))))
                .build();

        final Map<String, Object> values = BigtableSchemaUtil.toPrimitiveValues(row, BigtableSchemaUtil.toMap(families));
        // family-level encoding.format (text) cascades to its qualifiers
        Assertions.assertEquals(7L, values.get("fieldInherit"));
        // qualifier-level encoding.format overrides the family default
        Assertions.assertEquals(9L, values.get("fieldOverride"));
    }

    @Test
    public void testCellEncodingAvroReferenceInline() throws Exception {
        // Phase 4: encoding.reference supplies the Avro schema document for an avro-encoded
        // cell, replacing the need to declare nested fields on the qualifier
        final String avsc = """
                {
                  "type": "record",
                  "name": "profile",
                  "fields": [
                    { "name": "age", "type": "long" },
                    { "name": "city", "type": "string" }
                  ]
                }
                """;
        final com.google.gson.JsonObject reference = new com.google.gson.JsonObject();
        reference.addProperty("inline", avsc);
        final com.google.gson.JsonObject encoding = new com.google.gson.JsonObject();
        encoding.addProperty("format", "avro");
        encoding.add("reference", reference);
        final com.google.gson.JsonObject qualifier = new com.google.gson.JsonObject();
        qualifier.addProperty("name", "qProfile");
        qualifier.addProperty("field", "profile");
        qualifier.add("encoding", encoding);
        final com.google.gson.JsonObject family = new com.google.gson.JsonObject();
        family.addProperty("family", "f1");
        final com.google.gson.JsonArray qualifiers = new com.google.gson.JsonArray();
        qualifiers.add(qualifier);
        family.add("qualifiers", qualifiers);
        final com.google.gson.JsonArray familiesArray = new com.google.gson.JsonArray();
        familiesArray.add(family);

        final List<BigtableSchemaUtil.ColumnFamilyProperties> families = parseFamilies(familiesArray.toString());
        for (final BigtableSchemaUtil.ColumnFamilyProperties f : families) {
            Assertions.assertTrue(f.validate(0).isEmpty(), () -> f.validate(0).toString());
            f.setDefaults(BigtableSchemaUtil.Format.bytes, BigtableSchemaUtil.CellType.last);
            f.setupSource();
        }

        // the output schema field derives from the referenced avsc
        final Schema schema = BigtableSchemaUtil.createSchema(families);
        Assertions.assertEquals(Schema.Type.element, schema.getField("profile").getFieldType().getType());
        Assertions.assertTrue(schema.getField("profile").getFieldType().getElementSchema().hasField("age"));

        // an avro-encoded cell decodes with the referenced schema:
        // cell bytes = custom-encoding wrapper around a standard Avro binary record
        final org.apache.avro.Schema avroSchema = new org.apache.avro.Schema.Parser().parse(avsc);
        final org.apache.avro.generic.GenericRecord record = new org.apache.avro.generic.GenericData.Record(avroSchema);
        record.put("age", 30L);
        record.put("city", "tokyo");
        final byte[] recordBytes = AvroSchemaUtil.encode(record);
        final byte[] cellBytes = AvroSchemaUtil.encode(recordBytes);

        final Row row = Row.newBuilder()
                .setKey(ByteString.copyFromUtf8("key1"))
                .addFamilies(Family.newBuilder()
                        .setName("f1")
                        .addColumns(Column.newBuilder()
                                .setQualifier(ByteString.copyFromUtf8("qProfile"))
                                .addCells(Cell.newBuilder().setTimestampMicros(2000L).setValue(ByteString.copyFrom(cellBytes)))))
                .build();

        final Map<String, Object> values = BigtableSchemaUtil.toPrimitiveValues(row, BigtableSchemaUtil.toMap(families));
        // element cells decode into a GenericRecord backed by the referenced schema
        final org.apache.avro.generic.GenericRecord profile = (org.apache.avro.generic.GenericRecord) values.get("profile");
        Assertions.assertNotNull(profile);
        Assertions.assertEquals(30L, profile.get("age"));
        Assertions.assertEquals("tokyo", profile.get("city").toString());
    }

    @Test
    public void testCellEncodingValidation() {
        // conflicting legacy format and encoding.format is an assembly-time error
        final List<BigtableSchemaUtil.ColumnFamilyProperties> conflicting = parseFamilies("""
                [
                  { "family": "f1",
                    "qualifiers": [
                      { "name": "q1", "type": "long", "format": "text", "encoding": { "format": "bytes" } }
                    ]
                  }
                ]
                """);
        final List<String> errors = conflicting.getFirst().validate(0);
        Assertions.assertFalse(errors.isEmpty());
        Assertions.assertTrue(errors.getFirst().contains("conflicts with"), errors.toString());

        // encoding.reference requires an avro format
        final List<BigtableSchemaUtil.ColumnFamilyProperties> badReference = parseFamilies("""
                [
                  { "family": "f1",
                    "qualifiers": [
                      { "name": "q1", "encoding": { "format": "text", "reference": { "inline": "{}" } } }
                    ]
                  }
                ]
                """);
        final List<String> referenceErrors = badReference.getFirst().validate(0);
        Assertions.assertTrue(referenceErrors.stream().anyMatch(m -> m.contains("requires encoding.format avro")),
                referenceErrors.toString());
    }

    @Test
    public void testToByteStringObject() {
        Assertions.assertEquals(ByteString.EMPTY, BigtableSchemaUtil.toByteString(null));
        Assertions.assertEquals("abc", BigtableSchemaUtil.toByteString("abc").toStringUtf8());
        Assertions.assertTrue(Bytes.toBoolean(BigtableSchemaUtil.toByteString(true).toByteArray()));
        Assertions.assertArrayEquals(new byte[]{1,2,3}, BigtableSchemaUtil.toByteString(new byte[]{1,2,3}).toByteArray());
        Assertions.assertArrayEquals(new byte[]{1,2,3}, BigtableSchemaUtil.toByteString(ByteBuffer.wrap(new byte[]{1,2,3})).toByteArray());
        Assertions.assertArrayEquals(new byte[]{1,2,3}, BigtableSchemaUtil.toByteString(ByteString.copyFrom(new byte[]{1,2,3})).toByteArray());
        Assertions.assertArrayEquals(new byte[]{1,2,3}, BigtableSchemaUtil.toByteString(ByteArray.copyFrom(new byte[]{1,2,3})).toByteArray());
        Assertions.assertEquals(0, new BigDecimal("1.23").compareTo(Bytes.toBigDecimal(BigtableSchemaUtil.toByteString(new BigDecimal("1.23")).toByteArray())));
        Assertions.assertEquals((short) 3, Bytes.toShort(BigtableSchemaUtil.toByteString((short) 3).toByteArray()));
        Assertions.assertEquals(42, Bytes.toInt(BigtableSchemaUtil.toByteString(42).toByteArray()));
        Assertions.assertEquals(42L, Bytes.toLong(BigtableSchemaUtil.toByteString(42L).toByteArray()));
        Assertions.assertEquals(1.5F, Bytes.toFloat(BigtableSchemaUtil.toByteString(1.5F).toByteArray()));
        Assertions.assertEquals(2.5D, Bytes.toDouble(BigtableSchemaUtil.toByteString(2.5D).toByteArray()));
        Assertions.assertThrows(IllegalArgumentException.class, () -> BigtableSchemaUtil.toByteString(LocalDate.parse("2024-01-01")));
    }

    @Test
    public void testToByteStringReadOnlyByteBuffer() {
        // read-only ByteBuffers (e.g. ByteString.asReadOnlyByteBuffer()) have no accessible backing array
        final ByteBuffer readOnly = ByteString.copyFromUtf8("xyz").asReadOnlyByteBuffer();
        Assertions.assertEquals("xyz", BigtableSchemaUtil.toByteString(readOnly).toStringUtf8());

        final ByteBuffer readOnlyForText = ByteString.copyFromUtf8("xyz").asReadOnlyByteBuffer();
        Assertions.assertEquals(
                Base64.getEncoder().encodeToString("xyz".getBytes(StandardCharsets.UTF_8)),
                BigtableSchemaUtil.toByteStringText(readOnlyForText).toStringUtf8());

        final ByteBuffer readOnlyForBytes = ByteString.copyFromUtf8("xyz").asReadOnlyByteBuffer();
        Assertions.assertEquals("xyz", BigtableSchemaUtil.toByteStringBytes(readOnlyForBytes, null).toStringUtf8());
    }

    @Test
    public void testToByteStringText() {
        Assertions.assertEquals(ByteString.EMPTY, BigtableSchemaUtil.toByteStringText(null));
        Assertions.assertEquals("abc", BigtableSchemaUtil.toByteStringText("abc").toStringUtf8());
        Assertions.assertEquals("u", BigtableSchemaUtil.toByteStringText(new Utf8("u")).toStringUtf8());
        Assertions.assertEquals(
                Base64.getEncoder().encodeToString(new byte[]{1,2}),
                BigtableSchemaUtil.toByteStringText(new byte[]{1,2}).toStringUtf8());
        Assertions.assertEquals(
                Base64.getEncoder().encodeToString(new byte[]{1,2}),
                BigtableSchemaUtil.toByteStringText(ByteString.copyFrom(new byte[]{1,2})).toStringUtf8());
        Assertions.assertEquals(
                Base64.getEncoder().encodeToString(new byte[]{1,2}),
                BigtableSchemaUtil.toByteStringText(ByteArray.copyFrom(new byte[]{1,2})).toStringUtf8());
        Assertions.assertEquals("123", BigtableSchemaUtil.toByteStringText(123).toStringUtf8());
    }

    @Test
    public void testToByteStringBytesWithDynamicType() {
        Assertions.assertNull(BigtableSchemaUtil.toByteStringBytes(null, null));
        Assertions.assertEquals("u", Bytes.toString(BigtableSchemaUtil.toByteStringBytes(new Utf8("u"), null).toByteArray()));
        Assertions.assertEquals(123L, Bytes.toLong(BigtableSchemaUtil.toByteStringBytes("123", Schema.Type.int64).toByteArray()));
        Assertions.assertEquals(12, Bytes.toInt(BigtableSchemaUtil.toByteStringBytes(12L, Schema.Type.int32).toByteArray()));
        Assertions.assertEquals("42", Bytes.toString(BigtableSchemaUtil.toByteStringBytes(42, Schema.Type.string).toByteArray()));
    }

    @Test
    public void testConvertDynamicFieldValue() {
        // null dynamic type passes value through, null value stays null
        Assertions.assertEquals("v", BigtableSchemaUtil.convertDynamicFieldValue(null, "v"));
        Assertions.assertNull(BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.int64, null));

        Assertions.assertEquals("123", BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.string, 123));
        Assertions.assertEquals("j", BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.json, "j"));

        Assertions.assertEquals(Boolean.TRUE, BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.bool, "true"));
        Assertions.assertEquals(Boolean.TRUE, BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.bool, new Utf8("true")));
        Assertions.assertEquals(Boolean.TRUE, BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.bool, 1L));
        Assertions.assertEquals(Boolean.FALSE, BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.bool, 0.0D));
        Assertions.assertNull(BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.bool, List.of()));

        Assertions.assertEquals(Short.valueOf((short) 3), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.int16, "3"));
        Assertions.assertEquals(Short.valueOf((short) 4), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.int16, new Utf8("4")));
        Assertions.assertEquals(Short.valueOf((short) 5), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.int16, 5L));
        Assertions.assertEquals(Short.valueOf((short) 1), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.int16, Boolean.TRUE));

        Assertions.assertEquals(Integer.valueOf(7), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.int32, "7"));
        Assertions.assertEquals(Integer.valueOf(1), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.int32, Boolean.TRUE));
        Assertions.assertEquals(Integer.valueOf(8), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.int32, 8.9D));

        Assertions.assertEquals(Long.valueOf(8L), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.int64, "8"));
        Assertions.assertEquals(Long.valueOf(1L), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.int64, Boolean.TRUE));
        Assertions.assertEquals(Long.valueOf(9L), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.int64, 9));

        Assertions.assertEquals(Float.valueOf(1.5F), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.float32, "1.5"));
        Assertions.assertEquals(Float.valueOf(1F), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.float32, Boolean.TRUE));

        Assertions.assertEquals(Double.valueOf(2.5D), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.float64, "2.5"));
        Assertions.assertEquals(Double.valueOf(0D), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.float64, Boolean.FALSE));

        Assertions.assertEquals(
                Integer.valueOf((int) LocalDate.parse("2024-03-01").toEpochDay()),
                BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.date, "2024-03-01"));
        Assertions.assertEquals(Integer.valueOf(100), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.date, 100L));

        // TIME is micros-of-day
        Assertions.assertEquals(
                Long.valueOf(((12 * 3600 + 34 * 60 + 56) * 1_000_000L)),
                BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.time, "12:34:56"));

        // timestamps are epoch micros
        Assertions.assertEquals(
                Long.valueOf(1704067200000000L),
                BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.timestamp, "2024-01-01T00:00:00Z"));
        Assertions.assertEquals(Long.valueOf(9L), BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.timestamp, 9));

        Assertions.assertThrows(RuntimeException.class,
                () -> BigtableSchemaUtil.convertDynamicFieldValue(Schema.Type.bytes, "x"));
    }

    @Test
    public void testToMutationsSetCell() {
        final String config = """
                [
                  {
                    "family": "cf1",
                    "format": "bytes",
                    "timestampType": "fixed",
                    "timestampValue": "2024-01-01T00:00:00Z",
                    "qualifiers": [
                      { "name": "q1", "field": "stringField" },
                      { "name": "q2", "field": "longField" },
                      { "name": "q3", "field": "textField", "format": "text" },
                      { "name": "q4", "field": "dynamicField", "type": "int64" },
                      { "name": "q5", "field": "avroField", "format": "avro" },
                      { "name": "q6", "field": "stringField", "timestampType": "zero" },
                      { "name": "q7", "field": "stringField", "timestampType": "event" },
                      { "name": "q8", "field": "stringField", "timestampType": "field", "timestampField": "eventTimeField" },
                      { "name": "q9", "field": "missingField" }
                    ]
                  }
                ]
                """;

        final List<BigtableSchemaUtil.ColumnFamilyProperties> families = parseFamilies(config);
        for (int i = 0; i < families.size(); i++) {
            Assertions.assertTrue(families.get(i).validate(i).isEmpty());
        }
        for (final BigtableSchemaUtil.ColumnFamilyProperties family : families) {
            family.setDefaults(BigtableSchemaUtil.Format.bytes, null, null, null, null, (List<Schema.Field>) null);
            family.setupSink();
        }

        final Map<String, Object> primitiveValues = new HashMap<>();
        primitiveValues.put("stringField", "hello");
        primitiveValues.put("longField", 42L);
        primitiveValues.put("textField", "txt");
        primitiveValues.put("dynamicField", "123");
        primitiveValues.put("avroField", "avroValue");
        primitiveValues.put("eventTimeField", 1704067200123456L);
        final Map<String, Object> standardValues = new HashMap<>(primitiveValues);

        final org.joda.time.Instant eventTime = org.joda.time.Instant.parse("2024-01-01T00:00:00Z");
        final List<Mutation> mutations = BigtableSchemaUtil.toMutations(families, primitiveValues, standardValues, eventTime);

        Assertions.assertEquals(8, mutations.size()); // q9 has no value and is skipped
        for (final Mutation mutation : mutations) {
            Assertions.assertTrue(mutation.hasSetCell());
            Assertions.assertEquals("cf1", mutation.getSetCell().getFamilyName());
        }

        final long fixedMicros = 1704067200000000L;

        final Mutation.SetCell setCell1 = mutations.get(0).getSetCell();
        Assertions.assertEquals("q1", setCell1.getColumnQualifier().toStringUtf8());
        Assertions.assertEquals("hello", Bytes.toString(setCell1.getValue().toByteArray()));
        Assertions.assertEquals(fixedMicros, setCell1.getTimestampMicros());

        final Mutation.SetCell setCell2 = mutations.get(1).getSetCell();
        Assertions.assertEquals(42L, Bytes.toLong(setCell2.getValue().toByteArray()));

        final Mutation.SetCell setCell3 = mutations.get(2).getSetCell();
        Assertions.assertEquals("txt", setCell3.getValue().toStringUtf8());

        final Mutation.SetCell setCell4 = mutations.get(3).getSetCell();
        Assertions.assertEquals(123L, Bytes.toLong(setCell4.getValue().toByteArray()));

        final Mutation.SetCell setCell5 = mutations.get(4).getSetCell();
        final Object avroDecoded = BigtableSchemaUtil.toPrimitiveValue(
                BigtableSchemaUtil.Format.avro, Schema.FieldType.STRING, setCell5.getValue());
        Assertions.assertEquals("avroValue", avroDecoded.toString());

        Assertions.assertEquals(0L, mutations.get(5).getSetCell().getTimestampMicros());
        Assertions.assertEquals(eventTime.getMillis() * 1000L, mutations.get(6).getSetCell().getTimestampMicros());
        Assertions.assertEquals(1704067200123000L, mutations.get(7).getSetCell().getTimestampMicros());
    }

    @Test
    public void testToMutationsOtherOps() {
        final String config = """
                [
                  { "family": "cf2", "mutationOp": "DELETE_FROM_FAMILY" },
                  {
                    "family": "cf3",
                    "format": "bytes",
                    "qualifiers": [
                      { "name": "d1", "field": "f1", "mutationOp": "DELETE_FROM_COLUMN" },
                      { "name": "a1", "field": "longField", "mutationOp": "ADD_TO_CELL", "timestampType": "zero" },
                      { "name": "m1", "field": "doubleField", "mutationOp": "MERGE_TO_CELL" },
                      { "name": "t1", "field": "stringField", "mutationOp": "${op}" }
                    ]
                  }
                ]
                """;

        final List<BigtableSchemaUtil.ColumnFamilyProperties> families = parseFamilies(config);
        for (int i = 0; i < families.size(); i++) {
            Assertions.assertTrue(families.get(i).validate(i).isEmpty());
        }
        for (final BigtableSchemaUtil.ColumnFamilyProperties family : families) {
            family.setDefaults(BigtableSchemaUtil.Format.bytes, null, null, null, null, (List<Schema.Field>) null);
            family.setupSink();
        }

        final Map<String, Object> primitiveValues = new HashMap<>();
        primitiveValues.put("longField", 42L);
        primitiveValues.put("doubleField", 3.5D);
        primitiveValues.put("stringField", "hello");
        final Map<String, Object> standardValues = new HashMap<>(primitiveValues);
        standardValues.put("op", "SET_CELL");

        final org.joda.time.Instant eventTime = org.joda.time.Instant.parse("2024-01-01T00:00:00Z");
        final List<Mutation> mutations = BigtableSchemaUtil.toMutations(families, primitiveValues, standardValues, eventTime);

        Assertions.assertEquals(5, mutations.size());

        Assertions.assertTrue(mutations.get(0).hasDeleteFromFamily());
        Assertions.assertEquals("cf2", mutations.get(0).getDeleteFromFamily().getFamilyName());

        Assertions.assertTrue(mutations.get(1).hasDeleteFromColumn());
        Assertions.assertEquals("cf3", mutations.get(1).getDeleteFromColumn().getFamilyName());
        Assertions.assertEquals("d1", mutations.get(1).getDeleteFromColumn().getColumnQualifier().toStringUtf8());

        Assertions.assertTrue(mutations.get(2).hasAddToCell());
        final Mutation.AddToCell addToCell = mutations.get(2).getAddToCell();
        Assertions.assertEquals("cf3", addToCell.getFamilyName());
        Assertions.assertEquals("a1", addToCell.getColumnQualifier().getBytesValue().toStringUtf8());
        Assertions.assertEquals(42L, addToCell.getInput().getIntValue());
        Assertions.assertEquals(0L, addToCell.getTimestamp().getTimestampValue().getSeconds());

        Assertions.assertTrue(mutations.get(3).hasMergeToCell());
        final Mutation.MergeToCell mergeToCell = mutations.get(3).getMergeToCell();
        Assertions.assertEquals("m1", mergeToCell.getColumnQualifier().getBytesValue().toStringUtf8());
        Assertions.assertEquals(3.5D, mergeToCell.getInput().getFloatValue());

        // template mutationOp resolved from standard values
        Assertions.assertTrue(mutations.get(4).hasSetCell());
        final Mutation.SetCell setCell = mutations.get(4).getSetCell();
        Assertions.assertEquals("t1", setCell.getColumnQualifier().toStringUtf8());
        Assertions.assertEquals("hello", Bytes.toString(setCell.getValue().toByteArray()));
        Assertions.assertEquals(-1L, setCell.getTimestampMicros());
    }

    @Test
    public void testToMutationsWithoutQualifiers() {
        // qualifiers omitted: derived from the input schema fields on setDefaults
        final String config = """
                [
                  { "family": "cf1" },
                  { "family": "cf2", "qualifiers": [] }
                ]
                """;

        final List<BigtableSchemaUtil.ColumnFamilyProperties> families = parseFamilies(config);
        for (int i = 0; i < families.size(); i++) {
            Assertions.assertTrue(
                    families.get(i).validate(i).isEmpty(),
                    "columns without qualifiers must be valid: " + families.get(i).validate(i));
        }

        final List<Schema.Field> fields = List.of(
                Schema.Field.of("stringField", Schema.FieldType.STRING),
                Schema.Field.of("longField", Schema.FieldType.INT64));
        for (final BigtableSchemaUtil.ColumnFamilyProperties family : families) {
            family.setDefaults(BigtableSchemaUtil.Format.bytes, null, null, null, null, fields);
            family.setupSink();
        }

        final Map<String, Object> primitiveValues = new HashMap<>();
        primitiveValues.put("stringField", "hello");
        primitiveValues.put("longField", 42L);
        final Map<String, Object> standardValues = new HashMap<>(primitiveValues);

        final org.joda.time.Instant eventTime = org.joda.time.Instant.parse("2024-01-01T00:00:00Z");
        final List<Mutation> mutations = BigtableSchemaUtil.toMutations(families, primitiveValues, standardValues, eventTime);

        // both families derive a SET_CELL mutation per input field
        Assertions.assertEquals(4, mutations.size());

        Assertions.assertTrue(mutations.get(0).hasSetCell());
        Assertions.assertEquals("cf1", mutations.get(0).getSetCell().getFamilyName());
        Assertions.assertEquals("stringField", mutations.get(0).getSetCell().getColumnQualifier().toStringUtf8());
        Assertions.assertEquals("hello", Bytes.toString(mutations.get(0).getSetCell().getValue().toByteArray()));

        Assertions.assertTrue(mutations.get(1).hasSetCell());
        Assertions.assertEquals("cf1", mutations.get(1).getSetCell().getFamilyName());
        Assertions.assertEquals("longField", mutations.get(1).getSetCell().getColumnQualifier().toStringUtf8());
        Assertions.assertEquals(42L, Bytes.toLong(mutations.get(1).getSetCell().getValue().toByteArray()));

        Assertions.assertTrue(mutations.get(2).hasSetCell());
        Assertions.assertEquals("cf2", mutations.get(2).getSetCell().getFamilyName());
        Assertions.assertEquals("stringField", mutations.get(2).getSetCell().getColumnQualifier().toStringUtf8());

        Assertions.assertTrue(mutations.get(3).hasSetCell());
        Assertions.assertEquals("cf2", mutations.get(3).getSetCell().getFamilyName());
        Assertions.assertEquals("longField", mutations.get(3).getSetCell().getColumnQualifier().toStringUtf8());
    }

    private static List<BigtableSchemaUtil.ColumnFamilyProperties> createSourceFamilies() {
        final String config = """
                [
                  {
                    "family": "cf1",
                    "format": "bytes",
                    "qualifiers": [
                      { "name": "q1", "field": "stringField", "type": "string" },
                      { "name": "q2", "field": "longField", "type": "int64" }
                    ]
                  },
                  {
                    "family": "cf2",
                    "format": "text",
                    "cellType": "all",
                    "qualifiers": [
                      { "name": "q3", "field": "allField", "type": "string" }
                    ]
                  },
                  {
                    "family": "cf3",
                    "format": "bytes",
                    "cellType": "first",
                    "qualifiers": [
                      { "name": "q4", "field": "firstField", "type": "string" }
                    ]
                  }
                ]
                """;
        final List<BigtableSchemaUtil.ColumnFamilyProperties> families = parseFamilies(config);
        for (final BigtableSchemaUtil.ColumnFamilyProperties family : families) {
            family.setDefaults(BigtableSchemaUtil.Format.bytes, (BigtableSchemaUtil.CellType) null);
            family.setupSource();
        }
        return families;
    }

    private static Row createProtoRow() {
        return Row.newBuilder()
                .setKey(ByteString.copyFromUtf8("rowKey1"))
                .addFamilies(Family.newBuilder()
                        .setName("cf1")
                        .addColumns(Column.newBuilder()
                                .setQualifier(ByteString.copyFromUtf8("q1"))
                                .addCells(Cell.newBuilder()
                                        .setTimestampMicros(2000L)
                                        .setValue(ByteString.copyFrom(Bytes.toBytes("hello")))))
                        .addColumns(Column.newBuilder()
                                .setQualifier(ByteString.copyFromUtf8("q2"))
                                .addCells(Cell.newBuilder()
                                        .setTimestampMicros(1000L)
                                        .setValue(ByteString.copyFrom(Bytes.toBytes(42L))))))
                .addFamilies(Family.newBuilder()
                        .setName("cf2")
                        .addColumns(Column.newBuilder()
                                .setQualifier(ByteString.copyFromUtf8("q3"))
                                // Bigtable returns cells in descending timestamp order (newest first)
                                .addCells(Cell.newBuilder()
                                        .setTimestampMicros(2000L)
                                        .setValue(ByteString.copyFromUtf8("new")))
                                .addCells(Cell.newBuilder()
                                        .setTimestampMicros(1000L)
                                        .setValue(ByteString.copyFromUtf8("old")))))
                .addFamilies(Family.newBuilder()
                        .setName("cf3")
                        .addColumns(Column.newBuilder()
                                .setQualifier(ByteString.copyFromUtf8("q4"))
                                .addCells(Cell.newBuilder()
                                        .setTimestampMicros(2000L)
                                        .setValue(ByteString.copyFrom(Bytes.toBytes("new"))))
                                .addCells(Cell.newBuilder()
                                        .setTimestampMicros(1000L)
                                        .setValue(ByteString.copyFrom(Bytes.toBytes("old"))))))
                .addFamilies(Family.newBuilder()
                        .setName("unknownFamily")
                        .addColumns(Column.newBuilder()
                                .setQualifier(ByteString.copyFromUtf8("qx"))
                                .addCells(Cell.newBuilder()
                                        .setTimestampMicros(9000L)
                                        .setValue(ByteString.copyFromUtf8("ignored")))))
                .build();
    }

    @Test
    public void testToPrimitiveValuesFromProtoRow() {
        final List<BigtableSchemaUtil.ColumnFamilyProperties> families = createSourceFamilies();
        final Map<String, BigtableSchemaUtil.ColumnFamilyProperties> familyMap = BigtableSchemaUtil.toMap(families);
        Assertions.assertEquals(3, familyMap.size());
        Assertions.assertTrue(BigtableSchemaUtil.toMap(null).isEmpty());

        final Row row = createProtoRow();
        final Map<String, Object> primitiveValues = BigtableSchemaUtil.toPrimitiveValues(row, familyMap);

        Assertions.assertEquals("hello", primitiveValues.get("stringField"));
        Assertions.assertEquals(42L, primitiveValues.get("longField"));
        // cellType all keeps every cell value
        Assertions.assertEquals(List.of("new", "old"), primitiveValues.get("allField"));
        // cells are ordered newest first, so cellType first refers to the oldest (last in list)
        Assertions.assertEquals("old", primitiveValues.get("firstField"));
        Assertions.assertFalse(primitiveValues.containsKey("qx"));
    }

    @Test
    public void testGetRowMinMaxTimestamps() {
        final KV<Long, Long> minMax = BigtableSchemaUtil.getRowMinMaxTimestamps(createProtoRow());
        Assertions.assertEquals(1000L, minMax.getKey());
        Assertions.assertEquals(9000L, minMax.getValue());
    }

    @Test
    public void testConvertModelsRow() {
        final String config = """
                [
                  {
                    "family": "cf1",
                    "format": "bytes",
                    "qualifiers": [
                      { "name": "q1", "field": "stringField", "type": "string" },
                      { "name": "q2", "field": "longField", "type": "int64" }
                    ]
                  }
                ]
                """;
        final List<BigtableSchemaUtil.ColumnFamilyProperties> families = parseFamilies(config);
        for (final BigtableSchemaUtil.ColumnFamilyProperties family : families) {
            family.setDefaults(BigtableSchemaUtil.Format.bytes, (BigtableSchemaUtil.CellType) null);
            family.setupSource();
        }

        final com.google.cloud.bigtable.data.v2.models.Row row = com.google.cloud.bigtable.data.v2.models.Row.create(
                ByteString.copyFromUtf8("rowKey1"),
                List.of(
                        RowCell.create("cf1", ByteString.copyFromUtf8("q1"), 3000L, List.of(), ByteString.copyFrom(Bytes.toBytes("hello"))),
                        RowCell.create("cf1", ByteString.copyFromUtf8("q2"), 3000L, List.of(), ByteString.copyFrom(Bytes.toBytes(42L)))));

        final Map<String, Object> values = BigtableSchemaUtil.toPrimitiveValues(row, BigtableSchemaUtil.toMap(families));
        Assertions.assertEquals("hello", values.get("stringField"));
        Assertions.assertEquals(42L, values.get("longField"));
    }

    private static ByteBuffer bytes(final String text) {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    /** One record for each entry of the mutation, with the fields of the schema that the source declares. */
    @Test
    public void testConvertChangeStreamMutation() {
        final java.time.Instant commitTime = java.time.Instant.parse("2024-01-01T00:00:00.123456Z");
        final java.time.Instant lowWatermark = java.time.Instant.parse("2024-01-01T00:00:01Z");
        final ChangeStreamMutation mutation = ChangeStreamMutationFactory.createUserMutation(
                ByteString.copyFromUtf8("rk"), "cluster1", commitTime, 7,
                "token1", lowWatermark,
                "cf", ByteString.copyFromUtf8("q"), 1000L, ByteString.copyFromUtf8("v"),
                "cfDel",
                "cfCells", ByteString.copyFromUtf8("qc"), 500L, 2000L);

        final org.joda.time.Instant timestamp = org.joda.time.Instant.parse("2024-01-01T00:00:00Z");
        final List<MElement> elements = BigtableSchemaUtil.convert(mutation, "myinstance", "mytable", timestamp);

        Assertions.assertEquals(3, elements.size());
        for(final MElement element : elements) {
            Assertions.assertEquals(timestamp.getMillis(), element.getEpochMillis());
            Assertions.assertEquals(bytes("rk"), element.getPrimitiveValue("rowKey"));
            Assertions.assertEquals(false, element.getPrimitiveValue("isGC"));
            Assertions.assertEquals(7, element.getPrimitiveValue("tieBreaker"));
            Assertions.assertEquals(1704067200123456L, element.getPrimitiveValue("commitTimestamp"));
            Assertions.assertEquals("myinstance", element.getPrimitiveValue("sourceInstance"));
            Assertions.assertEquals("cluster1", element.getPrimitiveValue("sourceCluster"));
            Assertions.assertEquals("mytable", element.getPrimitiveValue("sourceTable"));
        }

        final MElement setCell = elements.get(0);
        Assertions.assertEquals(BigtableSchemaUtil.ModType.SET_CELL.getId(), setCell.getPrimitiveValue("modType"));
        Assertions.assertEquals("cf", setCell.getPrimitiveValue("columnFamily"));
        Assertions.assertEquals(bytes("q"), setCell.getPrimitiveValue("column"));
        Assertions.assertEquals(1000L, setCell.getPrimitiveValue("timestamp"));
        Assertions.assertNull(setCell.getPrimitiveValue("timestampFrom"));
        Assertions.assertNull(setCell.getPrimitiveValue("timestampTo"));
        Assertions.assertEquals(bytes("v"), setCell.getPrimitiveValue("value"));

        final MElement deleteFamily = elements.get(1);
        Assertions.assertEquals(BigtableSchemaUtil.ModType.DELETE_FAMILY.getId(), deleteFamily.getPrimitiveValue("modType"));
        Assertions.assertEquals("cfDel", deleteFamily.getPrimitiveValue("columnFamily"));
        for(final String field : List.of("column", "timestamp", "timestampFrom", "timestampTo", "value")) {
            Assertions.assertNull(deleteFamily.getPrimitiveValue(field), field);
        }

        final MElement deleteCells = elements.get(2);
        Assertions.assertEquals(BigtableSchemaUtil.ModType.DELETE_CELLS.getId(), deleteCells.getPrimitiveValue("modType"));
        Assertions.assertEquals("cfCells", deleteCells.getPrimitiveValue("columnFamily"));
        Assertions.assertEquals(bytes("qc"), deleteCells.getPrimitiveValue("column"));
        Assertions.assertNull(deleteCells.getPrimitiveValue("timestamp"));
        Assertions.assertEquals(500L, deleteCells.getPrimitiveValue("timestampFrom"));
        Assertions.assertEquals(2000L, deleteCells.getPrimitiveValue("timestampTo"));
        Assertions.assertNull(deleteCells.getPrimitiveValue("value"));
    }

    /** A garbage collection has no source cluster, and 0 as the end of a range means that it has none. */
    @Test
    public void testConvertChangeStreamGarbageCollection() {
        final ChangeStreamMutation mutation = ChangeStreamMutationFactory.createGcMutation(
                ByteString.copyFromUtf8("rk"), java.time.Instant.parse("2024-01-01T00:00:00Z"), 0,
                "cf", ByteString.copyFromUtf8("q"), 0L, 0L);

        final List<MElement> elements = BigtableSchemaUtil.convert(
                mutation, "myinstance", "mytable", org.joda.time.Instant.EPOCH);

        Assertions.assertEquals(1, elements.size());
        Assertions.assertEquals(true, elements.getFirst().getPrimitiveValue("isGC"));
        Assertions.assertEquals("", elements.getFirst().getPrimitiveValue("sourceCluster"));
        Assertions.assertEquals(0L, elements.getFirst().getPrimitiveValue("timestampFrom"));
        Assertions.assertNull(elements.getFirst().getPrimitiveValue("timestampTo"));
    }

    /** Writes to aggregate cells are neither lost nor taken for a new value of the cell. */
    @Test
    public void testConvertChangeStreamAggregateCells() {
        final ChangeStreamMutation mutation = ChangeStreamMutationFactory.createAggregateMutation(
                ByteString.copyFromUtf8("rk"), "cluster1", java.time.Instant.parse("2024-01-01T00:00:00Z"), 0,
                "cfSum", ByteString.copyFromUtf8("q"), 3000L);

        final List<MElement> elements = BigtableSchemaUtil.convert(
                mutation, "myinstance", "mytable", org.joda.time.Instant.EPOCH);

        Assertions.assertEquals(2, elements.size());
        for(final MElement element : elements) {
            Assertions.assertEquals(BigtableSchemaUtil.ModType.UNKNOWN.getId(), element.getPrimitiveValue("modType"));
            Assertions.assertEquals("cfSum", element.getPrimitiveValue("columnFamily"));
            Assertions.assertEquals(bytes("q"), element.getPrimitiveValue("column"));
            Assertions.assertEquals(3000L, element.getPrimitiveValue("timestamp"));
            Assertions.assertNull(element.getPrimitiveValue("value"));
        }
    }

    /**
     * Within a stage the next step gets the record as it is, without a coder in between: its bytes have to be
     * readable for the converters of the sinks.
     */
    @Test
    public void testConvertChangeStreamMutationToJson() {
        final ChangeStreamMutation mutation = ChangeStreamMutationFactory.createUserMutation(
                ByteString.copyFromUtf8("rk"), "cluster1", java.time.Instant.parse("2024-01-01T00:00:00Z"), 7,
                "token1", java.time.Instant.parse("2024-01-01T00:00:01Z"),
                "cf", ByteString.copyFromUtf8("q"), 1000L, ByteString.copyFromUtf8("v"),
                "cfDel",
                "cfCells", ByteString.copyFromUtf8("qc"), 0L, 2000L);
        final Schema schema = BigtableSchemaUtil.createChangeRecordMutationSchema();

        final List<JsonObject> records = BigtableSchemaUtil
                .convert(mutation, "myinstance", "mytable", org.joda.time.Instant.EPOCH)
                .stream()
                .map(element -> element.convert(schema, DataType.AVRO))
                .map(element -> AvroToJsonConverter.convertObject((GenericRecord) element.getValue()))
                .toList();

        Assertions.assertEquals(
                List.of("SET_CELL", "DELETE_FAMILY", "DELETE_CELLS"),
                records.stream().map(record -> record.get("modType").getAsString()).toList());
        for(final JsonObject record : records) {
            Assertions.assertEquals(schema.getFields().size(), record.size(), record.toString());
            Assertions.assertEquals(base64("rk"), record.get("rowKey").getAsString());
        }
        Assertions.assertEquals(base64("q"), records.getFirst().get("column").getAsString());
        Assertions.assertEquals(base64("v"), records.getFirst().get("value").getAsString());
    }

    private static String base64(final String text) {
        return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    public void testGetModType() {
        Assertions.assertEquals(
                BigtableSchemaUtil.ModType.SET_CELL,
                BigtableSchemaUtil.getModType(SetCell.create("cf", ByteString.copyFromUtf8("q"), 1L, ByteString.copyFromUtf8("v"))));
        Assertions.assertEquals(
                BigtableSchemaUtil.ModType.DELETE_FAMILY,
                BigtableSchemaUtil.getModType(DeleteFamily.create("cf")));
        Assertions.assertEquals(
                BigtableSchemaUtil.ModType.DELETE_CELLS,
                BigtableSchemaUtil.getModType(DeleteCells.create("cf", ByteString.copyFromUtf8("q"), Range.TimestampRange.create(0L, 1000L))));
        Assertions.assertEquals(0, BigtableSchemaUtil.ModType.SET_CELL.getId());
        Assertions.assertEquals(1, BigtableSchemaUtil.ModType.DELETE_FAMILY.getId());
        Assertions.assertEquals(2, BigtableSchemaUtil.ModType.DELETE_CELLS.getId());
        Assertions.assertEquals(3, BigtableSchemaUtil.ModType.UNKNOWN.getId());
    }

    @Test
    public void testResolveMutationOp() {
        Assertions.assertEquals(
                BigtableSchemaUtil.MutationOp.SET_CELL,
                BigtableSchemaUtil.resolveMutationOp("SET_CELL", null, null));
        Assertions.assertEquals(
                BigtableSchemaUtil.MutationOp.DELETE_FROM_ROW,
                BigtableSchemaUtil.resolveMutationOp("DELETE_FROM_ROW", null, null));
    }

    @Test
    public void testCreateCellSchemas() {
        final Schema cellSchema = BigtableSchemaUtil.createCellSchema();
        Assertions.assertTrue(cellSchema.hasField("rowKey"));
        Assertions.assertTrue(cellSchema.hasField("family"));
        Assertions.assertTrue(cellSchema.hasField("qualifier"));
        Assertions.assertTrue(cellSchema.hasField("value"));
        Assertions.assertTrue(cellSchema.hasField("timestamp"));
        Assertions.assertEquals(Schema.Type.timestamp, cellSchema.getField("timestamp").getFieldType().getType());

        final org.apache.avro.Schema avroSchema = BigtableSchemaUtil.createCellAvroSchema();
        Assertions.assertNotNull(avroSchema.getField("rowKey"));
        Assertions.assertNotNull(avroSchema.getField("family"));
        Assertions.assertNotNull(avroSchema.getField("qualifier"));
        Assertions.assertNotNull(avroSchema.getField("value"));
        Assertions.assertNotNull(avroSchema.getField("timestamp"));
    }

    @Test
    public void testCreateChangeRecordMutationSchema() {
        final Schema schema = BigtableSchemaUtil.createChangeRecordMutationSchema();
        Assertions.assertTrue(schema.hasField("rowKey"));
        Assertions.assertTrue(schema.hasField("modType"));
        Assertions.assertTrue(schema.hasField("commitTimestamp"));
        Assertions.assertTrue(schema.hasField("sourceCluster"));
        Assertions.assertTrue(schema.hasField("tieBreaker"));
        Assertions.assertTrue(schema.hasField("value"));
    }

    // remove hadoop serialize format
    /*
    @Test
    public void testToByteStringHadoop() {
        final Schema schema = Schema.builder()
                .withField("stringField", Schema.FieldType.STRING)
                .withField("intField", Schema.FieldType.INT32)
                .withField("longField", Schema.FieldType.INT64)
                .withField("floatField", Schema.FieldType.FLOAT32)
                .withField("doubleField", Schema.FieldType.FLOAT64)
                .withField("timestampField", Schema.FieldType.TIMESTAMP)
                .withField("dateField", Schema.FieldType.DATE)
                .withField("stringArrayField", Schema.FieldType.array(Schema.FieldType.STRING))
                .withField("intArrayField", Schema.FieldType.array(Schema.FieldType.INT32))
                .withField("elementField", Schema.FieldType.element(Schema.builder()
                        .withField("stringField", Schema.FieldType.STRING)
                        .withField("longField", Schema.FieldType.STRING)
                        .withField("stringArrayField", Schema.FieldType.array(Schema.FieldType.STRING))
                        .build()))
                .build();

        final MElement element = MElement.builder()
                .withString("stringField", "stringValue")
                .withInt32("intField", 10)
                .withInt64("longField", 10L)
                .withFloat32("floatField", 10.10F)
                .withFloat64("doubleField", 10.10D)
                .withTimestamp("timestampField", Instant.parse("2024-11-01T00:00:00Z"))
                .withDate("dateField", LocalDate.parse("2024-10-10"))
                .withStringList("stringArrayField", List.of("a","b","c"))
                .withStringList("intArrayField", List.of())
                .withMap("elementField", Map.of(
                        "stringField", "childStringValue",
                        "longField", 10L,
                        "stringArrayField", List.of("A", "B", "C")))
                .build();

        final ByteString byteString = BigtableSchemaUtil.toByteStringHadoop(element.asPrimitiveMap());
        final Map<String, Object> values = (Map<String, Object>) BigtableSchemaUtil.toPrimitiveValueFromWritable(Schema.FieldType.element(schema), byteString);
        Assertions.assertEquals("stringValue", values.get("stringField"));
        Assertions.assertEquals(10, values.get("intField"));
        Assertions.assertEquals(10L, values.get("longField"));
        Assertions.assertEquals(10.10F, values.get("floatField"));
        Assertions.assertEquals(10.10D, values.get("doubleField"));
        Assertions.assertEquals(DateTimeUtil.toEpochMicroSecond(Instant.parse("2024-11-01T00:00:00Z")), values.get("timestampField"));
        Assertions.assertEquals(Long.valueOf(LocalDate.of(2024,10,10).toEpochDay()).intValue(), values.get("dateField"));
        Assertions.assertEquals(List.of("a","b","c"), values.get("stringArrayField"));
        final Map<String, Object> child = (Map<String, Object>) values.get("elementField");
        Assertions.assertEquals("childStringValue", child.get("stringField"));
        Assertions.assertEquals(10L, child.get("longField"));
        Assertions.assertEquals(List.of("A", "B", "C"), child.get("stringArrayField"));
    }
     */

}
