package com.mercari.solution.util.pipeline.cdc;

import com.google.api.services.bigquery.model.RangePartitioning;
import com.google.api.services.bigquery.model.Table;
import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableReference;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.api.services.bigquery.model.TimePartitioning;
import com.mercari.solution.module.MElement;
import org.joda.time.Instant;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class BigQueryMergeStatementTest {

    private static final String STAGING = "p.d.staging";

    private static TableFieldSchema field(final String name, final String type) {
        return new TableFieldSchema().setName(name).setType(type);
    }

    private static Table table(final TableFieldSchema... fields) {
        return new Table()
                .setTableReference(new TableReference().setProjectId("p").setDatasetId("d").setTableId("Orders"))
                .setSchema(new TableSchema().setFields(List.of(fields)));
    }

    private static Table orders() {
        return table(field("Id", "STRING"), field("createdDate", "DATE"), field("amount", "INTEGER"), field("loadedAt", "TIMESTAMP"))
                .setTimePartitioning(new TimePartitioning().setType("DAY").setField("createdDate"));
    }

    private static BigQueryMergeStatement.Contents contents(
            final List<String> keys, final List<String> after, final List<String> before) {
        return new BigQueryMergeStatement.Contents(10, 0, List.of(keys), after, before);
    }

    private static BigQueryMergeStatement statement(final Table table, final BigQueryMergeStatement.Contents contents) {
        return BigQueryMergeStatement.of(STAGING, table, contents, false);
    }

    @Test
    public void testMerge() {
        final BigQueryMergeStatement statement = statement(
                orders(), contents(List.of("id"), List.of("createdDate", "amount"), List.of("amount")));
        // the source has the key in another case, and the column of the destination no change has is not written
        Assertions.assertEquals("""
                MERGE `p.d.Orders` AS T
                USING (
                  SELECT
                    op,
                    COALESCE(JSON_VALUE(keys, '$."id"'), JSON_QUERY(keys, '$."id"')) AS k0,
                    CAST(JSON_VALUE(after, '$."amount"') AS INT64) AS c0,
                    CAST(JSON_VALUE(after, '$."createdDate"') AS DATE) AS c1
                  FROM `p.d.staging`
                  WHERE destination = @destination
                  QUALIFY ROW_NUMBER() OVER (PARTITION BY JSON_VALUE(keys, '$."id"') ORDER BY sequence DESC) = 1
                ) AS S
                ON T.`Id` = S.k0
                WHEN MATCHED AND S.op = 'DELETE' THEN DELETE
                WHEN MATCHED THEN UPDATE SET `amount` = S.c0, `createdDate` = S.c1
                WHEN NOT MATCHED AND S.op != 'DELETE' THEN INSERT (`Id`, `amount`, `createdDate`) VALUES (S.k0, S.c0, S.c1)""",
                statement.mergeQuery(null));
    }

    @Test
    public void testPartitionFilter() {
        final BigQueryMergeStatement statement = statement(
                orders(), contents(List.of("id"), List.of("createdDate", "amount"), List.of("createdDate")));
        final String query = statement.partitionsQuery();
        // the row may be in the partition of the old value
        Assertions.assertTrue(query.contains("CAST(JSON_VALUE(before, '$.\"createdDate\"') AS DATE) AS v1"), query);
        Assertions.assertTrue(query.contains("DATE_TRUNC(v, DAY)"), query);
        // a change stream without old values must not go unnoticed
        Assertions.assertTrue(query.contains("OR (op = 'UPDATE' AND IFNULL(before, '{}') = '{}')"), query);
        // nor a snapshot read: the destination may have the row in another partition
        Assertions.assertTrue(query.contains("OR op = 'SNAPSHOT'"), query);

        final var partitions = new BigQueryMergeStatement.Partitions(List.of("2026-01-05", "2026-03-01"), 0);
        Assertions.assertTrue(statement.isFiltered(partitions));
        final String merge = statement.mergeQuery(partitions);
        Assertions.assertTrue(merge.contains(
                "ON T.`Id` = S.k0 AND DATE_TRUNC(T.`createdDate`, DAY) IN (DATE '2026-01-05', DATE '2026-03-01')\n"), merge);
    }

    @Test
    public void testNoFilterWhenAPartitionIsUnknown() {
        final BigQueryMergeStatement statement = statement(
                orders(), contents(List.of("id"), List.of("createdDate", "amount"), List.of()));
        final var partitions = new BigQueryMergeStatement.Partitions(List.of("2026-01-05"), 1);
        Assertions.assertFalse(statement.isFiltered(partitions));
        Assertions.assertEquals(statement.mergeQuery(null), statement.mergeQuery(partitions));
    }

    @Test
    public void testNoPartitionsQueryWithoutThePartitioningColumn() {
        final Table unpartitioned = orders().setTimePartitioning(null);
        final Table ingestionTime = orders().setTimePartitioning(new TimePartitioning().setType("DAY"));
        final var contents = contents(List.of("id"), List.of("createdDate", "amount"), List.of());
        Assertions.assertNull(statement(unpartitioned, contents).partitionsQuery());
        Assertions.assertNull(statement(ingestionTime, contents).partitionsQuery());
        // the changes do not have the column
        Assertions.assertNull(statement(orders(), contents(List.of("id"), List.of("amount"), List.of())).partitionsQuery());
    }

    @Test
    public void testPartitionedByKey() {
        final BigQueryMergeStatement statement = statement(
                orders(), contents(List.of("createdDate", "id"), List.of("amount"), List.of()));
        final String query = statement.partitionsQuery();
        Assertions.assertTrue(query.contains("CAST(JSON_VALUE(keys, '$.\"createdDate\"') AS DATE) AS v0"), query);
        Assertions.assertFalse(query.contains("v1"), query);
    }

    @Test
    public void testIntegerRangePartition() {
        final Table table = table(field("id", "INT64"), field("bucket", "INT64"))
                .setRangePartitioning(new RangePartitioning().setField("bucket")
                        .setRange(new RangePartitioning.Range().setStart(0L).setEnd(100L).setInterval(10L)));
        final BigQueryMergeStatement statement = statement(
                table, contents(List.of("id"), List.of("bucket"), List.of("bucket")));
        Assertions.assertTrue(statement.partitionsQuery().contains(
                "IF(v >= 0 AND v < 100, 0 + DIV(v - 0, 10) * 10, NULL)"), statement.partitionsQuery());
        final String merge = statement.mergeQuery(new BigQueryMergeStatement.Partitions(List.of("20", "90"), 0));
        Assertions.assertTrue(merge.contains(
                "AND ((T.`bucket` >= 20 AND T.`bucket` < 30) OR (T.`bucket` >= 90 AND T.`bucket` < 100))"), merge);
    }

    @Test
    public void testOnlyKeys() {
        // deletes only, or a table that has nothing but its key
        final String merge = statement(orders(), contents(List.of("id"), List.of(), List.of())).mergeQuery(null);
        Assertions.assertFalse(merge.contains("UPDATE"), merge);
        Assertions.assertTrue(merge.contains("INSERT (`Id`) VALUES (S.k0)"), merge);
    }

    @Test
    public void testNestedTypes() {
        final Table table = table(
                field("id", "INT64"),
                field("it's", "BYTES"),
                field("tags", "STRING").setMode("REPEATED"),
                field("address", "RECORD").setFields(List.of(field("city", "STRING"), field("since", "TIMESTAMP"))));
        final String merge = statement(table, contents(List.of("id"), List.of("it's", "tags", "address"), List.of())).mergeQuery(null);
        Assertions.assertTrue(merge.contains("FROM_BASE64(JSON_VALUE(after, '$.\"it\\'s\"'))"), merge);
        Assertions.assertTrue(merge.contains(
                "ARRAY(SELECT COALESCE(JSON_VALUE(e0, '$'), JSON_QUERY(e0, '$')) FROM UNNEST(JSON_QUERY_ARRAY(after, '$.\"tags\"')) AS e0 WITH OFFSET AS o0"), merge);
        Assertions.assertTrue(merge.contains("IF(JSON_QUERY(after, '$.\"address\"') IS NULL, NULL, STRUCT("), merge);
        Assertions.assertTrue(merge.contains("JSON_VALUE(after, '$.\"address\".\"since\"')"), merge);
    }

    @Test
    public void testUnknownColumn() {
        final var contents = contents(List.of("id"), List.of("amount", "added"), List.of());
        final IllegalArgumentException e = Assertions.assertThrows(
                IllegalArgumentException.class, () -> statement(orders(), contents));
        Assertions.assertTrue(e.getMessage().contains("[added]"), e.getMessage());
        Assertions.assertFalse(BigQueryMergeStatement.of(STAGING, orders(), contents, true).mergeQuery(null).contains("added"));
    }

    @Test
    public void testIllegalKeys() {
        // a NULL never matches: the row would be inserted again by every change
        Assertions.assertThrows(IllegalArgumentException.class, () -> statement(orders(),
                new BigQueryMergeStatement.Contents(10, 1, List.of(List.of("id")), List.of("amount"), List.of())));
        Assertions.assertThrows(IllegalArgumentException.class, () -> statement(orders(),
                new BigQueryMergeStatement.Contents(10, 0, List.of(List.of("id"), List.of("amount", "id")), List.of(), List.of())));
        Assertions.assertThrows(IllegalArgumentException.class, () -> statement(orders(),
                contents(List.of("unknown"), List.of("amount"), List.of())));
    }

    @Test
    public void testStagingRow() {
        final Map<String, Object> values = new HashMap<>();
        values.put("table", "Orders");
        values.put("op", "DELETE");
        values.put("keys", "{\"id\":\"1\"}");
        values.put("before", "{\"amount\":\"2\"}");
        values.put("sequence", "ff/1");
        final TableRow row = BigQueryChangeMerge.toStagingRow(MElement.of(values, Instant.EPOCH), "p.d.Orders");
        Assertions.assertEquals("p.d.Orders", row.get("destination"));
        Assertions.assertEquals("DELETE", row.get("op"));
        // ordered as text by the MERGE
        Assertions.assertEquals("00000000000000ff/0000000000000001", row.get("sequence"));
        Assertions.assertEquals("{\"amount\":\"2\"}", row.get("before"));
        Assertions.assertNull(row.get("after"));
        values.remove("keys");
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> BigQueryChangeMerge.toStagingRow(MElement.of(values, Instant.EPOCH), "p.d.Orders"));
    }

}
