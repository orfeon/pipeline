package com.mercari.solution.util.schema.converter;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.mercari.solution.TestDatum;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.joda.time.Instant;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.Base64;
import java.util.List;

public class AvroToJsonConverterTest {

    private static final double DELTA = 1e-15;

    @Test
    public void test() {
        final GenericRecord record = TestDatum.generateRecord();
        final JsonObject json = new Gson().fromJson(AvroToJsonConverter.convert(record), JsonObject.class);
        testFlatField(json);
        final JsonObject childJson = json.get("recordField").getAsJsonObject();
        testFlatField(childJson);
        for(JsonElement g : childJson.get("recordArrayField").getAsJsonArray()) {
            testFlatField(g.getAsJsonObject());
        }
        final JsonObject grandchildJson = childJson.get("recordField").getAsJsonObject();
        testFlatField(grandchildJson);

        for(JsonElement c : json.get("recordArrayField").getAsJsonArray()) {
            testFlatField(c.getAsJsonObject());
            final JsonObject gc = c.getAsJsonObject().get("recordField").getAsJsonObject();
            testFlatField(gc);
            for(JsonElement g : c.getAsJsonObject().get("recordArrayField").getAsJsonArray()) {
                testFlatField(g.getAsJsonObject());
            }
        }
    }

    @Test
    public void testNestedArray() {
        final Schema schema = SchemaBuilder.record("nested").fields()
                .name("ids").type().array().items().array().items().longType().noDefault()
                .endRecord();
        final GenericRecord record = new GenericData.Record(schema);
        record.put("ids", List.of(List.of(1L, 2L), List.of(3L)));
        final JsonObject json = new Gson().fromJson(AvroToJsonConverter.convert(record), JsonObject.class);
        Assertions.assertEquals("[[1,2],[3]]", json.get("ids").toString());
    }

    @Test
    public void testNull() {
        final GenericRecord record = TestDatum.generateRecordNull();
        final JsonObject json = new Gson().fromJson(AvroToJsonConverter.convert(record), JsonObject.class);
        testFlatFieldNull(json);
        final JsonObject childJson = json.get("recordField").getAsJsonObject();
        testFlatFieldNull(childJson);
        for(JsonElement g : childJson.get("recordArrayField").getAsJsonArray()) {
            testFlatFieldNull(g.getAsJsonObject());
        }
        final JsonObject grandchildJson = childJson.get("recordField").getAsJsonObject();
        testFlatFieldNull(grandchildJson);

        for(JsonElement c : json.get("recordArrayField").getAsJsonArray()) {
            testFlatFieldNull(c.getAsJsonObject());
            final JsonObject gc = c.getAsJsonObject().get("recordField").getAsJsonObject();
            testFlatFieldNull(gc);
            for(JsonElement g : c.getAsJsonObject().get("recordArrayField").getAsJsonArray()) {
                testFlatFieldNull(g.getAsJsonObject());
            }
        }
    }

    private void testFlatField(final JsonObject jsonObject) {
        Assertions.assertEquals(TestDatum.getBooleanFieldValue(), jsonObject.get("booleanField").getAsBoolean());
        Assertions.assertEquals(TestDatum.getStringFieldValue(), jsonObject.get("stringField").getAsString());
        Assertions.assertEquals(TestDatum.getBytesFieldValue(), new String(
                Base64.getDecoder().decode(jsonObject.get("bytesField").getAsString()), StandardCharsets.UTF_8));
        Assertions.assertEquals(TestDatum.getIntFieldValue().intValue(), jsonObject.get("intField").getAsInt());
        Assertions.assertEquals(TestDatum.getLongFieldValue().longValue(), jsonObject.get("longField").getAsLong());
        Assertions.assertEquals(TestDatum.getFloatFieldValue(), jsonObject.get("floatField").getAsFloat(), DELTA);
        Assertions.assertEquals(TestDatum.getDoubleFieldValue(), jsonObject.get("doubleField").getAsDouble(), DELTA);
        Assertions.assertEquals(TestDatum.getDateFieldValue().toEpochDay(), LocalDate.parse(jsonObject.get("dateField").getAsString()).toEpochDay());
        Assertions.assertEquals(TestDatum.getTimeFieldValue().toSecondOfDay(), LocalTime.parse(jsonObject.get("timeField").getAsString()).toSecondOfDay());
        Assertions.assertEquals(TestDatum.getTimestampFieldValue().getMillis(), Instant.parse(jsonObject.get("timestampField").getAsString()).getMillis());
        Assertions.assertEquals(TestDatum.getDecimalFieldValue().toString(), jsonObject.get("decimalField").getAsString());
        // TODO array check
    }

    private void testFlatFieldNull(final JsonObject jsonObject) {
        Assertions.assertTrue(jsonObject.get("booleanField").isJsonNull());
        Assertions.assertTrue(jsonObject.get("bytesField").isJsonNull());
        Assertions.assertTrue(jsonObject.get("stringField").isJsonNull());
        Assertions.assertTrue(jsonObject.get("intField").isJsonNull());
        Assertions.assertTrue(jsonObject.get("longField").isJsonNull());
        Assertions.assertTrue(jsonObject.get("floatField").isJsonNull());
        Assertions.assertTrue(jsonObject.get("doubleField").isJsonNull());
        Assertions.assertTrue(jsonObject.get("dateField").isJsonNull());
        Assertions.assertTrue(jsonObject.get("timeField").isJsonNull());
        Assertions.assertTrue(jsonObject.get("timestampField").isJsonNull());
        Assertions.assertTrue(jsonObject.get("decimalField").isJsonNull());
    }

    @Test
    public void testMap() {
        // A map, a map of records and an array of maps are JSON objects (they were left out).
        final Schema child = SchemaBuilder.record("child").fields()
                .requiredString("name")
                .endRecord();
        final Schema schema = SchemaBuilder.record("root").fields()
                .name("doubles").type().map().values().doubleType().noDefault()
                .name("optional").type().nullable().map().values().nullable().longType().noDefault()
                .name("children").type().map().values(child).noDefault()
                .name("maps").type().array().items().map().values().stringType().noDefault()
                .name("nulls").type().map().values().nullType().noDefault()
                .name("dates").type().map().values(
                        org.apache.avro.LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT))).noDefault()
                .endRecord();
        final GenericRecord childRecord = new GenericData.Record(child);
        childRecord.put("name", "c");
        final java.util.Map<String, Object> optional = new java.util.HashMap<>();
        optional.put("x", 1L);
        optional.put("y", null);
        final GenericRecord record = new GenericData.Record(schema);
        record.put("doubles", java.util.Map.of("1-2", 2.4d));
        record.put("optional", optional);
        record.put("children", java.util.Map.of("k", childRecord));
        record.put("maps", List.of(java.util.Map.of("a", "b"), java.util.Map.of()));
        record.put("nulls", java.util.Collections.singletonMap("n", null));
        record.put("dates", java.util.Map.of("d", (int) LocalDate.of(2026, 10, 3).toEpochDay()));

        final JsonObject json = new Gson().fromJson(AvroToJsonConverter.convert(record), JsonObject.class);
        Assertions.assertEquals(2.4d, json.getAsJsonObject("doubles").get("1-2").getAsDouble(), DELTA);
        Assertions.assertEquals(1L, json.getAsJsonObject("optional").get("x").getAsLong());
        Assertions.assertTrue(json.getAsJsonObject("optional").get("y").isJsonNull());
        Assertions.assertEquals("c", json.getAsJsonObject("children").getAsJsonObject("k").get("name").getAsString());
        Assertions.assertEquals(2, json.getAsJsonArray("maps").size());
        Assertions.assertEquals("b", json.getAsJsonArray("maps").get(0).getAsJsonObject().get("a").getAsString());
        Assertions.assertEquals(0, json.getAsJsonArray("maps").get(1).getAsJsonObject().size());
        // a map of the null type (its only value is null)
        Assertions.assertTrue(json.getAsJsonObject("nulls").get("n").isJsonNull());
        // a value is formatted by its logical type, as a field of that type is
        Assertions.assertEquals("2026-10-03", json.getAsJsonObject("dates").get("d").getAsString());

        record.put("optional", null);
        final JsonObject nulled = AvroToJsonConverter.convertObject(record);
        Assertions.assertTrue(nulled.get("optional").isJsonNull());
    }

}
