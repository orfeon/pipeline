package com.mercari.solution.util.pipeline.cdc;

import com.google.api.services.bigquery.model.RangePartitioning;
import com.google.api.services.bigquery.model.Table;
import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableReference;
import com.google.api.services.bigquery.model.TableSchema;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * The SQL that applies change records held in a staging table to a BigQuery table, without any access to BigQuery:
 * every statement is derived from the resource of the destination table and from what the staged changes contain.
 *
 * <p>The staging table keeps the values of a change as the JSON text of the envelope, so one table holds the changes
 * of every destination, and a value is only converted by the {@code MERGE}, to the type its column has then.</p>
 *
 * <p>What the statement reads of the destination decides its cost. Without a partition filter BigQuery looks for the
 * keys in every partition. {@link #partitionsQuery} finds the partitions the changed rows are in, and the
 * {@code MERGE} names them as literals, the form BigQuery prunes by.</p>
 */
public class BigQueryMergeStatement {

    public static final String COLUMN_DESTINATION = "destination";
    public static final String COLUMN_OP = "op";
    public static final String COLUMN_SEQUENCE = "sequence";
    public static final String COLUMN_KEYS = "keys";
    public static final String COLUMN_BEFORE = "before";
    public static final String COLUMN_AFTER = "after";

    /** The query parameter that selects the changes of one destination. */
    public static final String PARAMETER_DESTINATION = "destination";

    private static final String DELETE = ChangeRecord.Op.DELETE.name();
    private static final String UPDATE = ChangeRecord.Op.UPDATE.name();
    private static final String SNAPSHOT = ChangeRecord.Op.SNAPSHOT.name();

    /** What the staged changes of a destination contain. {@code keySets} has the key columns of each shape of key. */
    public record Contents(
            long changes,
            long nullKeys,
            List<List<String>> keySets,
            List<String> afterColumns,
            List<String> beforeColumns) {
    }

    /** The partitions the changed rows are in, as the text of their first value; unknown for {@code unknowns} changes. */
    public record Partitions(List<String> values, long unknowns) {
    }

    private record Column(String source, TableFieldSchema field) {
    }

    private final String stagingTable;
    private final Table destination;
    private final List<Column> keys;
    private final List<Column> columns;
    private final Column partitionColumn;
    private final boolean partitionInAfter;
    private final boolean partitionInBefore;

    private BigQueryMergeStatement(
            final String stagingTable,
            final Table destination,
            final List<Column> keys,
            final List<Column> columns,
            final Column partitionColumn,
            final boolean partitionInAfter,
            final boolean partitionInBefore) {

        this.stagingTable = stagingTable;
        this.destination = destination;
        this.keys = keys;
        this.columns = columns;
        this.partitionColumn = partitionColumn;
        this.partitionInAfter = partitionInAfter;
        this.partitionInBefore = partitionInBefore;
    }

    public static TableSchema stagingSchema() {
        return new TableSchema().setFields(List.of(
                new TableFieldSchema().setName(COLUMN_DESTINATION).setType("STRING").setMode("REQUIRED"),
                new TableFieldSchema().setName(COLUMN_OP).setType("STRING").setMode("REQUIRED"),
                new TableFieldSchema().setName(COLUMN_SEQUENCE).setType("STRING").setMode("REQUIRED"),
                new TableFieldSchema().setName(COLUMN_KEYS).setType("STRING").setMode("REQUIRED"),
                new TableFieldSchema().setName(COLUMN_BEFORE).setType("STRING").setMode("NULLABLE"),
                new TableFieldSchema().setName(COLUMN_AFTER).setType("STRING").setMode("NULLABLE")));
    }

    /** Reads the {@link Contents} of one destination: a single row with the fields of the record. */
    public static String contentsQuery(final String stagingTable) {
        return """
                WITH c AS (
                  SELECT
                    PARSE_JSON(keys, wide_number_mode=>'round') AS k,
                    PARSE_JSON(after, wide_number_mode=>'round') AS a,
                    PARSE_JSON(before, wide_number_mode=>'round') AS b
                  FROM %s
                  WHERE destination = @destination
                )
                SELECT
                  (SELECT COUNT(*) FROM c) AS changes,
                  (SELECT COUNTIF(EXISTS(SELECT 1 FROM UNNEST(JSON_KEYS(k, 1)) AS n WHERE JSON_TYPE(k[n]) = 'null')) FROM c) AS nullKeys,
                  ARRAY(SELECT DISTINCT TO_JSON_STRING(ARRAY(SELECT n FROM UNNEST(JSON_KEYS(k, 1)) AS n ORDER BY n)) FROM c) AS keySets,
                  ARRAY(SELECT DISTINCT n FROM c, UNNEST(JSON_KEYS(a, 1)) AS n) AS afterColumns,
                  ARRAY(SELECT DISTINCT n FROM c, UNNEST(JSON_KEYS(b, 1)) AS n) AS beforeColumns
                """.formatted(quote(stagingTable));
    }

    /**
     * Matches the columns of the changes with those of the destination (by name, ignoring the case as BigQuery does).
     *
     * @param ignoreUnknownColumns whether a changed column the destination does not have is left out. Otherwise it is
     *                             an error, as its values would be lost
     */
    public static BigQueryMergeStatement of(
            final String stagingTable,
            final Table destination,
            final Contents contents,
            final boolean ignoreUnknownColumns) {

        final String name = tableName(destination.getTableReference());
        if(contents.keySets().size() != 1 || contents.keySets().getFirst().isEmpty()) {
            throw new IllegalArgumentException(
                    "The changes of table: " + name + " must all have the same key columns. found: " + contents.keySets());
        }
        if(contents.nullKeys() > 0) {
            // NULL equals nothing in a join: the row would be inserted again by every change. The null-safe
            // comparison is no way out, BigQuery runs it as a cross join with the whole table
            throw new IllegalArgumentException(
                    contents.nullKeys() + " changes of table: " + name + " have a NULL in their key, which can not be merged");
        }

        final List<Column> keys = new ArrayList<>();
        for(final String key : contents.keySets().getFirst()) {
            final TableFieldSchema field = findField(destination, key);
            if(field == null) {
                throw new IllegalArgumentException("Table: " + name + " does not have the key column: " + key + " of the changes");
            }
            if(isRepeated(field) || isRecord(field)) {
                throw new IllegalArgumentException("Table: " + name + " has the key column: " + key + " as an ARRAY or STRUCT");
            }
            keys.add(new Column(key, field));
        }

        final List<Column> columns = new ArrayList<>();
        final Collection<String> unknowns = new TreeSet<>();
        for(final String column : new TreeSet<>(contents.afterColumns())) {
            final TableFieldSchema field = findField(destination, column);
            if(field == null) {
                unknowns.add(column);
            } else if(keys.stream().noneMatch(k -> k.field() == field)) {
                if(columns.stream().anyMatch(c -> c.field() == field)) {
                    throw new IllegalArgumentException(
                            "The changes of table: " + name + " have more than one column: " + column + " that differ only in case");
                }
                columns.add(new Column(column, field));
            }
        }
        if(!unknowns.isEmpty() && !ignoreUnknownColumns) {
            throw new IllegalArgumentException(
                    "Table: " + name + " does not have the columns: " + unknowns + " of the changes. Add them to the table, "
                            + "or set ignoreUnknownValues: true to leave them out");
        }

        final TableFieldSchema partitionField = partitionField(destination);
        Column partitionColumn = null;
        boolean inAfter = false;
        boolean inBefore = false;
        if(partitionField != null) {
            partitionColumn = keys.stream().filter(k -> k.field() == partitionField).findFirst().orElse(null);
            if(partitionColumn == null) {
                final List<String> sources = new ArrayList<>();
                sources.addAll(contents.afterColumns());
                sources.addAll(contents.beforeColumns());
                final List<String> names = sources.stream()
                        .filter(s -> s.equalsIgnoreCase(partitionField.getName()))
                        .distinct()
                        .toList();
                if(names.size() == 1) {
                    partitionColumn = new Column(names.getFirst(), partitionField);
                    inAfter = contents.afterColumns().contains(names.getFirst());
                    inBefore = contents.beforeColumns().contains(names.getFirst());
                }
            }
        }
        return new BigQueryMergeStatement(stagingTable, destination, keys, columns, partitionColumn, inAfter, inBefore);
    }

    /**
     * Reads the {@link Partitions} the changed rows are in, as a single row; null when the destination is not
     * partitioned by a column the changes carry.
     *
     * <p>A row can be in the partition of any value its partitioning column has in a change, before or after it. A
     * change that does not tell (a delete or an update without old values, a snapshot read, a NULL) counts as
     * unknown.</p>
     */
    public String partitionsQuery() {
        if(partitionColumn == null) {
            return null;
        }
        final String path = path("$", partitionColumn.source());
        final TableFieldSchema field = partitionColumn.field();
        final List<String> values = new ArrayList<>();
        final String unknown;
        if(keys.contains(partitionColumn)) {
            values.add(value(field, COLUMN_KEYS, path, 0));
            unknown = "v0 IS NULL";
        } else {
            values.add(partitionInAfter ? value(field, COLUMN_AFTER, path, 0) : "CAST(NULL AS " + type(field) + ")");
            values.add(partitionInBefore ? value(field, COLUMN_BEFORE, path, 0) : "CAST(NULL AS " + type(field) + ")");
            unknown = "IF(op = '" + DELETE + "', v1 IS NULL, v0 IS NULL)"
                    // an update without any old value does not tell whether the row has moved
                    + " OR (op = '" + UPDATE + "' AND IFNULL(before, '{}') = '{}')"
                    // a snapshot read does not tell whether the destination has the row, nor where
                    + " OR op = '" + SNAPSHOT + "'"
                    // a row whose old value is NULL is in the partition of NULL
                    + (partitionInBefore
                    ? " OR IFNULL(JSON_TYPE(JSON_QUERY(PARSE_JSON(before, wide_number_mode=>'round'), " + path + ")) = 'null', FALSE)"
                    : "");
        }
        final StringBuilder select = new StringBuilder();
        final List<String> names = new ArrayList<>();
        for(int i = 0; i < values.size(); i++) {
            select.append(", ").append(values.get(i)).append(" AS v").append(i);
            names.add("v" + i);
        }
        return """
                WITH c AS (
                  SELECT op, before%s
                  FROM %s
                  WHERE destination = @destination
                ), parts AS (
                  SELECT DISTINCT %s AS part
                  FROM c, UNNEST([%s]) AS v
                  WHERE v IS NOT NULL
                )
                SELECT
                  ARRAY(SELECT CAST(part AS STRING) FROM parts WHERE part IS NOT NULL ORDER BY part) AS partitions,
                  (SELECT COUNTIF(%s) FROM c) + (SELECT COUNTIF(part IS NULL) FROM parts) AS unknowns
                """.formatted(select, quote(stagingTable), partitionOf("v"), String.join(", ", names), unknown);
    }

    /**
     * The {@code MERGE} that brings the destination to the last change of every key.
     *
     * <p>A change replaces the row: a column that some changes have and the last change of a row does not becomes NULL.
     * A column of the destination that no change has is left as it is.</p>
     *
     * @param partitions the partitions that hold the changed rows, or null to look for them in the whole table. It is
     *                   also looked for in the whole table when some are unknown
     */
    public String mergeQuery(final Partitions partitions) {
        final List<String> select = new ArrayList<>();
        final List<String> on = new ArrayList<>();
        final List<String> insertColumns = new ArrayList<>();
        final List<String> insertValues = new ArrayList<>();
        final List<String> sets = new ArrayList<>();
        final List<String> identity = new ArrayList<>();
        for(int i = 0; i < keys.size(); i++) {
            final Column key = keys.get(i);
            final String name = quote(key.field().getName());
            select.add(value(key.field(), COLUMN_KEYS, path("$", key.source()), 0) + " AS k" + i);
            identity.add("JSON_VALUE(keys, " + path("$", key.source()) + ")");
            on.add("T." + name + " = S.k" + i);
            insertColumns.add(name);
            insertValues.add("S.k" + i);
        }
        for(int i = 0; i < columns.size(); i++) {
            final Column column = columns.get(i);
            final String name = quote(column.field().getName());
            select.add(value(column.field(), COLUMN_AFTER, path("$", column.source()), 0) + " AS c" + i);
            insertColumns.add(name);
            insertValues.add("S.c" + i);
            sets.add(name + " = S.c" + i);
        }
        if(isFiltered(partitions)) {
            on.add(partitionFilter(partitions.values()));
        }

        final StringBuilder sql = new StringBuilder()
                .append("MERGE ").append(quote(tableName(destination.getTableReference()))).append(" AS T\n")
                .append("USING (\n  SELECT\n    op,\n    ").append(String.join(",\n    ", select)).append("\n")
                .append("  FROM ").append(quote(stagingTable)).append("\n")
                .append("  WHERE destination = @destination\n")
                .append("  QUALIFY ROW_NUMBER() OVER (PARTITION BY ").append(String.join(", ", identity))
                .append(" ORDER BY sequence DESC) = 1\n")
                .append(") AS S\n")
                .append("ON ").append(String.join(" AND ", on)).append("\n")
                .append("WHEN MATCHED AND S.op = '").append(DELETE).append("' THEN DELETE\n");
        if(!sets.isEmpty()) {
            sql.append("WHEN MATCHED THEN UPDATE SET ").append(String.join(", ", sets)).append("\n");
        }
        return sql
                .append("WHEN NOT MATCHED AND S.op != '").append(DELETE).append("' THEN INSERT (")
                .append(String.join(", ", insertColumns)).append(") VALUES (")
                .append(String.join(", ", insertValues)).append(")")
                .toString();
    }

    /** Whether {@link #mergeQuery} reads only the given partitions. */
    public boolean isFiltered(final Partitions partitions) {
        return partitionColumn != null && partitions != null && partitions.unknowns() == 0 && !partitions.values().isEmpty();
    }

    private String partitionFilter(final List<String> values) {
        final String column = "T." + quote(partitionColumn.field().getName());
        final RangePartitioning range = destination.getRangePartitioning();
        if(range != null) {
            return "(" + values.stream()
                    .map(Long::parseLong)
                    .map(v -> "(" + column + " >= " + v + " AND " + column + " < " + Math.addExact(v, range.getRange().getInterval()) + ")")
                    .collect(Collectors.joining(" OR ")) + ")";
        }
        final String type = type(partitionColumn.field());
        return partitionOf(column) + " IN (" + values.stream()
                .map(v -> type + " " + literal(v))
                .collect(Collectors.joining(", ")) + ")";
    }

    // the first value of the partition a value is in; NULL outside the range of an integer partitioning
    private String partitionOf(final String value) {
        final RangePartitioning range = destination.getRangePartitioning();
        if(range != null) {
            final long start = range.getRange().getStart();
            final long interval = range.getRange().getInterval();
            return "IF(%1$s >= %2$d AND %1$s < %3$d, %2$d + DIV(%1$s - %2$d, %4$d) * %4$d, NULL)"
                    .formatted(value, start, range.getRange().getEnd(), interval);
        }
        return type(partitionColumn.field()) + "_TRUNC(" + value + ", " + destination.getTimePartitioning().getType() + ")";
    }

    private static TableFieldSchema partitionField(final Table table) {
        if(table.getRangePartitioning() != null) {
            return findField(table, table.getRangePartitioning().getField());
        }
        // a table partitioned by ingestion time has no such field
        if(table.getTimePartitioning() != null && table.getTimePartitioning().getField() != null) {
            return findField(table, table.getTimePartitioning().getField());
        }
        return null;
    }

    private static TableFieldSchema findField(final Table table, final String name) {
        return table.getSchema().getFields().stream()
                .filter(f -> f.getName().equalsIgnoreCase(name))
                .findFirst()
                .orElse(null);
    }

    // The value of a field read from JSON text. doc is an expression of that text and path a literal.
    private static String value(final TableFieldSchema field, final String doc, final String path, final int depth) {
        if(!isRepeated(field)) {
            return single(field, doc, path, depth);
        }
        final String e = "e" + depth;
        // an array of a table can not hold a NULL
        return "ARRAY(SELECT " + single(field, e, "'$'", depth + 1)
                + " FROM UNNEST(JSON_QUERY_ARRAY(" + doc + ", " + path + ")) AS " + e + " WITH OFFSET AS o" + depth
                + " WHERE " + e + " IS NOT NULL AND " + e + " != 'null' ORDER BY o" + depth + ")";
    }

    private static String single(final TableFieldSchema field, final String doc, final String path, final int depth) {
        final String text = "JSON_VALUE(" + doc + ", " + path + ")";
        final String json = "JSON_QUERY(" + doc + ", " + path + ")";
        final String type = type(field);
        return switch (type) {
            case "STRING" -> "COALESCE(" + text + ", " + json + ")";
            case "INT64", "FLOAT64", "BOOL", "NUMERIC", "BIGNUMERIC", "DATE", "INTERVAL" -> "CAST(" + text + " AS " + type + ")";
            // BigQuery keeps microseconds and refuses a text with more digits
            case "TIMESTAMP", "DATETIME", "TIME" -> "CAST(REGEXP_REPLACE(" + text + ", r'(\\.\\d{6})\\d+', r'\\1') AS " + type + ")";
            case "BYTES" -> "FROM_BASE64(" + text + ")";
            case "GEOGRAPHY" -> "ST_GEOGFROMTEXT(" + text + ")";
            // the text of a JSON value, or the value itself
            case "JSON" -> "PARSE_JSON(COALESCE(" + text + ", " + json + "), wide_number_mode=>'round')";
            case "STRUCT" -> {
                final String parent = path.substring(1, path.length() - 1);
                yield "IF(" + json + " IS NULL, NULL, STRUCT(" + field.getFields().stream()
                        .map(f -> value(f, doc, "'" + parent + step(f.getName()) + "'", depth) + " AS " + quote(f.getName()))
                        .collect(Collectors.joining(", ")) + "))";
            }
            default -> throw new IllegalArgumentException("Column: " + field.getName() + " has the type: " + type + ", which can not be merged");
        };
    }

    private static boolean isRepeated(final TableFieldSchema field) {
        return "REPEATED".equalsIgnoreCase(field.getMode());
    }

    private static boolean isRecord(final TableFieldSchema field) {
        return "STRUCT".equals(type(field));
    }

    private static String type(final TableFieldSchema field) {
        final String type = field.getType().toUpperCase(Locale.ROOT);
        return switch (type) {
            case "INTEGER" -> "INT64";
            case "FLOAT" -> "FLOAT64";
            case "BOOLEAN" -> "BOOL";
            case "RECORD" -> "STRUCT";
            default -> type;
        };
    }

    private static String path(final String parent, final String name) {
        return "'" + parent + step(name) + "'";
    }

    private static String step(final String name) {
        if(name.indexOf('"') >= 0) {
            throw new IllegalArgumentException("Illegal column name: " + name);
        }
        return ".\"" + name.replace("\\", "\\\\").replace("'", "\\'") + "\"";
    }

    private static String literal(final String text) {
        return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'";
    }

    private static String quote(final String identifier) {
        if(identifier.indexOf('`') >= 0 || identifier.indexOf('\\') >= 0 || identifier.indexOf('\n') >= 0) {
            throw new IllegalArgumentException("Illegal identifier: " + identifier);
        }
        return "`" + identifier + "`";
    }

    public static String tableName(final TableReference table) {
        return table.getProjectId() + "." + table.getDatasetId() + "." + table.getTableId();
    }

}
