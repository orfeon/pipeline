package com.mercari.solution.util.schema;

import com.google.gson.JsonParser;
import com.mercari.solution.module.Schema;
import com.mercari.solution.util.schema.converter.ElementToAvroConverter;
import com.mercari.solution.util.schema.converter.JsonToElementConverter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

public class SchemaTest {

    @Test
    public void testParseFields() {

        final String schemaJson = """
                {
                  "fields": [
                    { "name": "stringField", "type": "string", "default": "ok", "mode": "nullable" },
                    { "name": "intField", "type": "int" },
                    { "name": "longField", "type": "long" },
                    { "name": "floatField", "type": "float" },
                    { "name": "doubleField", "type": "double" },
                    { "name": "booleanField", "type": "boolean" },
                    { "name": "bytesField", "type": "bytes" },
                    { "name": "dateField", "type": "date" },
                    { "name": "timeField", "type": "date" },
                    { "name": "timestampField", "type": "date" },
                    { "name": "jsonField", "type": "json" },
                    { "name": "enumerationField", "type": "enum", "symbols": ["red","blue","yellow"] },
                    { "name": "arrayStringField", "type": "string", "mode": "repeated" },
                    { "name": "mapElementField", "type": "map", "valueType": "element", "fields": [
                      { "name": "stringField", "type": "string" },
                      { "name": "intField", "type": "int" },
                      { "name": "longField", "type": "long" },
                      { "name": "floatField", "type": "float" },
                      { "name": "doubleField", "type": "double" },
                      { "name": "booleanField", "type": "boolean" },
                      { "name": "bytesField", "type": "bytes" },
                      { "name": "dateField", "type": "date" },
                      { "name": "timeField", "type": "date" },
                      { "name": "timestampField", "type": "date" },
                      { "name": "jsonField", "type": "json" },
                      { "name": "enumerationField", "type": "enum", "symbols": ["red","blue","yellow"] },
                      { "name": "arrayStringField", "type": "string", "mode": "repeated" }
                    ] }
                  ]
                }
                """;

        final Schema schema = Schema.parse(schemaJson);
        final org.apache.avro.Schema avroSchema = ElementToAvroConverter.convertSchema("root", schema.getFields());
    }

    @Test
    public void testParseMapMode() {
        // The mode of a map field is the field's: repeated is an array of maps, not a map of arrays.
        final Schema schema = Schema.parse("""
                {
                  "fields": [
                    { "name": "points", "type": "map", "valueType": "float64", "mode": "repeated" },
                    { "name": "attrs", "type": "map", "valueType": "float64" },
                    { "name": "must", "type": "map", "valueType": "string", "mode": "required" },
                    { "name": "items", "type": "map", "valueType": "element", "mode": "repeated", "fields": [
                      { "name": "tags", "type": "string", "mode": "repeated" }
                    ] }
                  ]
                }
                """);

        final Schema.FieldType points = schema.getField("points").getFieldType();
        Assertions.assertEquals(Schema.Type.array, points.getType());
        Assertions.assertEquals(Schema.Type.map, points.getArrayValueType().getType());
        Assertions.assertEquals(Schema.Type.float64, points.getArrayValueType().getMapValueType().getType());

        final Schema.FieldType attrs = schema.getField("attrs").getFieldType();
        Assertions.assertEquals(Schema.Type.map, attrs.getType());
        Assertions.assertEquals(Schema.Type.float64, attrs.getMapValueType().getType());

        final Schema.FieldType must = schema.getField("must").getFieldType();
        Assertions.assertEquals(Schema.Type.map, must.getType());
        Assertions.assertFalse(must.getNullable());
        Assertions.assertEquals(Schema.Type.string, must.getMapValueType().getType());

        // the fields of an element value keep their own mode
        final Schema.FieldType item = schema.getField("items").getFieldType().getArrayValueType().getMapValueType();
        Assertions.assertEquals(Schema.Type.element, item.getType());
        Assertions.assertEquals(Schema.Type.array, item.getElementSchema().getField("tags").getFieldType().getType());

        // JSON values are read by that shape
        final Map<String, Object> values = JsonToElementConverter.convert(schema.getFields(), JsonParser.parseString("""
                { "points": [ { "1-2": 2.4, "1-3": 12 }, { "1-2": 2.5 } ], "attrs": { "a": 1.5 } }
                """));
        Assertions.assertEquals(List.of(Map.of("1-2", 2.4d, "1-3", 12d), Map.of("1-2", 2.5d)), values.get("points"));
        Assertions.assertEquals(Map.of("a", 1.5d), values.get("attrs"));
    }

}
