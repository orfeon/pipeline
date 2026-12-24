package com.mercari.solution.util.pipeline.cdc;

import com.google.api.client.googleapis.json.GoogleJsonResponseException;
import com.google.api.services.bigquery.Bigquery;
import com.google.api.services.bigquery.model.Clustering;
import com.google.api.services.bigquery.model.DmlStatistics;
import com.google.api.services.bigquery.model.EncryptionConfiguration;
import com.google.api.services.bigquery.model.GetQueryResultsResponse;
import com.google.api.services.bigquery.model.Job;
import com.google.api.services.bigquery.model.JobConfiguration;
import com.google.api.services.bigquery.model.JobConfigurationQuery;
import com.google.api.services.bigquery.model.QueryParameter;
import com.google.api.services.bigquery.model.QueryParameterType;
import com.google.api.services.bigquery.model.QueryParameterValue;
import com.google.api.services.bigquery.model.Table;
import com.google.api.services.bigquery.model.TableCell;
import com.google.api.services.bigquery.model.TableReference;
import com.google.api.services.bigquery.model.TableRow;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import com.mercari.solution.module.MElement;
import com.mercari.solution.module.Schema;
import com.mercari.solution.util.cloud.google.BigQueryUtil;
import com.mercari.solution.util.coder.ElementCoder;
import com.mercari.solution.util.domain.text.template.StringFunctions;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryOptions;
import org.apache.beam.sdk.io.gcp.bigquery.TableDestination;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowJsonCoder;
import org.apache.beam.sdk.io.gcp.bigquery.WriteResult;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.ValueProvider;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Distinct;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.Wait;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Applies a bounded set of change records to BigQuery tables with one {@code MERGE} per table: the changes are loaded
 * into a staging table of this run, every destination is merged from it, and the staging table is deleted.
 *
 * <p>A {@code MERGE} is atomic and applies the last change of every key, so the same changes can be applied again
 * after a failure. Any failure fails the job: a change that is not applied must not be taken as done by what waits
 * on the output.</p>
 *
 * <p>Outputs one element per merged table (see {@link #schema()}).</p>
 */
public class BigQueryChangeMerge extends PTransform<PCollection<MElement>, PCollection<MElement>> {

    private static final Logger LOG = LoggerFactory.getLogger(BigQueryChangeMerge.class);

    // only for the staging table of a job that does not get to its end
    private static final long STAGING_EXPIRATION_MILLIS = 7 * 24 * 60 * 60 * 1000L;

    /** What is the same for every destination. */
    public record Settings(
            String name,
            String stagingTable,
            boolean partitionFilter,
            boolean ignoreUnknownColumns,
            String kmsKey,
            String reservation) implements Serializable {
    }

    private final Settings settings;
    private final SerializableFunction<MElement, String> destinationFunction;
    private final String gcsTempLocation;

    public BigQueryChangeMerge(
            final Settings settings,
            final SerializableFunction<MElement, String> destinationFunction,
            final String gcsTempLocation) {

        this.settings = settings;
        this.destinationFunction = destinationFunction;
        this.gcsTempLocation = gcsTempLocation;
    }

    public static Schema schema() {
        return Schema.builder()
                .withField("table", Schema.FieldType.STRING)
                .withField("changes", Schema.FieldType.INT64)
                .withField("insertedRows", Schema.FieldType.INT64)
                .withField("updatedRows", Schema.FieldType.INT64)
                .withField("deletedRows", Schema.FieldType.INT64)
                .withField("partitions", Schema.FieldType.INT64.withNullable(true))
                .withField("totalBytesProcessed", Schema.FieldType.INT64)
                .withField("jobId", Schema.FieldType.STRING)
                .build();
    }

    @Override
    public PCollection<MElement> expand(final PCollection<MElement> input) {

        final PCollection<TableRow> changes = input
                .apply("GlobalWindow", Window.into(new GlobalWindows()))
                .apply("ToStagingRow", ParDo.of(new ToStagingRowDoFn(destinationFunction)))
                .setCoder(TableRowJsonCoder.of());

        final PCollection<String> created = input.getPipeline()
                .apply("StagingTable", Create.of(settings.stagingTable()).withCoder(StringUtf8Coder.of()))
                .apply("CreateStagingTable", ParDo.of(new CreateStagingTableDoFn(settings)));

        // Without any change BigQueryIO still loads an empty file, and a step that waits with Wait.on does not wait
        // when it has no element. So what is loaded ends only once the table is made, and what follows the load is
        // told to wait for the load itself.
        final PCollection<TableRow> rows = PCollectionList.of(changes)
                .and(created
                        .apply("AfterStagingTable", ParDo.of(new NothingDoFn<String, TableRow>()))
                        .setCoder(TableRowJsonCoder.of()))
                .apply("WaitStagingTable", Flatten.pCollections())
                .setCoder(TableRowJsonCoder.of());

        BigQueryIO.Write<TableRow> write = BigQueryIO.writeTableRows()
                .to(settings.stagingTable())
                .withSchema(BigQueryMergeStatement.stagingSchema())
                .withMethod(BigQueryIO.Write.Method.FILE_LOADS)
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_NEVER)
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND)
                // the table is made by this job
                .withoutValidation();
        if(settings.kmsKey() != null) {
            write = write.withKmsKey(settings.kmsKey());
        }
        if(settings.reservation() != null) {
            write = write.withLoadJobReservation(settings.reservation());
        }
        if(gcsTempLocation != null) {
            write = write.withCustomGcsTempLocation(ValueProvider.StaticValueProvider.of(gcsTempLocation));
        }
        final WriteResult loaded = rows.apply("LoadChanges", write);

        final PCollection<MElement> merged = changes
                .apply("Destinations", ParDo.of(new DestinationDoFn()))
                .setCoder(StringUtf8Coder.of())
                .apply("DistinctDestinations", Distinct.create())
                .apply("WaitLoad", Wait.on(loaded.getSuccessfulTableLoads()))
                .apply("Merge", ParDo.of(new MergeDoFn(settings)))
                .setCoder(ElementCoder.of(schema()));

        created
                .apply("WaitMerge", Wait.on(merged, loaded.getSuccessfulTableLoads()))
                .apply("DeleteStagingTable", ParDo.of(new DeleteStagingTableDoFn()));

        // what waits on the output waits for the load as well, also when nothing is merged
        return PCollectionList.of(merged)
                .and(loaded.getSuccessfulTableLoads()
                        .apply("AfterLoad", ParDo.of(new NothingDoFn<TableDestination, MElement>()))
                        .setCoder(ElementCoder.of(schema())))
                .apply("Output", Flatten.pCollections())
                .setCoder(ElementCoder.of(schema()));
    }

    /** The staging row of a change record. */
    static TableRow toStagingRow(final MElement element, final String destination) {
        final Map<String, Object> values = element.asPrimitiveMap();
        final Object keys = values.get(ChangeRecord.FIELD_KEYS);
        if(keys == null) {
            throw new IllegalArgumentException("A change record of table: " + destination + " has no keys: " + values);
        }
        return new TableRow()
                .set(BigQueryMergeStatement.COLUMN_DESTINATION, destination)
                .set(BigQueryMergeStatement.COLUMN_OP, ChangeRecord.getOp(element).name())
                .set(BigQueryMergeStatement.COLUMN_SEQUENCE, ChangeRecord.padSequence(
                        String.valueOf(values.get(ChangeRecord.FIELD_SEQUENCE))))
                .set(BigQueryMergeStatement.COLUMN_KEYS, keys.toString())
                .set(BigQueryMergeStatement.COLUMN_BEFORE, text(values.get(ChangeRecord.FIELD_BEFORE)))
                .set(BigQueryMergeStatement.COLUMN_AFTER, text(values.get(ChangeRecord.FIELD_AFTER)));
    }

    private static String text(final Object value) {
        return value == null ? null : value.toString();
    }

    /** Merges the staged changes of one destination. The jobs have ids of their own, so a retry takes their outcome. */
    public static MElement merge(
            final Bigquery bigquery,
            final String projectId,
            final Settings settings,
            final String destination) throws IOException, InterruptedException {

        final TableReference reference = BigQueryUtil.getTableReference(destination, projectId);
        final Table table = bigquery.tables()
                .get(reference.getProjectId(), reference.getDatasetId(), reference.getTableId())
                .execute();
        table.setTableReference(reference);
        final String jobId = BigQueryUtil.getTableReference(settings.stagingTable(), projectId).getTableId()
                + "-" + StringFunctions.sha256Hex(destination).substring(0, 16);

        final Job contentsJob = run(bigquery, projectId, settings, table, jobId + "-contents", destination,
                BigQueryMergeStatement.contentsQuery(settings.stagingTable()));
        final BigQueryMergeStatement.Contents contents = contents(firstRow(bigquery, contentsJob));
        final BigQueryMergeStatement statement = BigQueryMergeStatement.of(
                settings.stagingTable(), table, contents, settings.ignoreUnknownColumns());

        BigQueryMergeStatement.Partitions partitions = null;
        if(settings.partitionFilter()) {
            final String query = statement.partitionsQuery();
            if(query != null) {
                final List<TableCell> row = firstRow(bigquery, run(
                        bigquery, projectId, settings, table, jobId + "-partitions", destination, query));
                partitions = new BigQueryMergeStatement.Partitions(texts(row.get(0)), number(row.get(1)));
            }
            // a table without partitions has nothing to limit
            final boolean partitioned = table.getTimePartitioning() != null || table.getRangePartitioning() != null;
            if(partitioned && !statement.isFiltered(partitions)) {
                LOG.warn("bigquery sink module[{}] looks for the changed rows in every partition of table: {} : {}",
                        settings.name(), destination, partitions == null
                                ? "it is not partitioned by a column the changes have"
                                : partitions.unknowns() + " of " + contents.changes() + " changes do not tell the partition of their row");
            }
        }

        final Job job = run(bigquery, projectId, settings, table, jobId + "-merge", destination, statement.mergeQuery(partitions));
        final DmlStatistics dml = job.getStatistics().getQuery().getDmlStats();
        final Map<String, Object> values = new HashMap<>();
        values.put("table", BigQueryMergeStatement.tableName(reference));
        values.put("changes", contents.changes());
        values.put("insertedRows", dml == null || dml.getInsertedRowCount() == null ? 0L : dml.getInsertedRowCount());
        values.put("updatedRows", dml == null || dml.getUpdatedRowCount() == null ? 0L : dml.getUpdatedRowCount());
        values.put("deletedRows", dml == null || dml.getDeletedRowCount() == null ? 0L : dml.getDeletedRowCount());
        values.put("partitions", statement.isFiltered(partitions) ? (long) partitions.values().size() : null);
        values.put("totalBytesProcessed", job.getStatistics().getTotalBytesProcessed());
        values.put("jobId", job.getJobReference().getJobId());
        LOG.info("bigquery sink module[{}] merged: {}", settings.name(), values);
        return MElement.of(values, Instant.now());
    }

    private static Job run(
            final Bigquery bigquery,
            final String projectId,
            final Settings settings,
            final Table table,
            final String jobId,
            final String destination,
            final String query) throws IOException, InterruptedException {

        return BigQueryUtil.runJob(
                bigquery, projectId, table.getLocation(), jobId, jobConfiguration(settings, destination, query));
    }

    static JobConfiguration jobConfiguration(final Settings settings, final String destination, final String query) {
        final JobConfigurationQuery configuration = new JobConfigurationQuery()
                .setQuery(query)
                .setUseLegacySql(false)
                .setParameterMode("NAMED")
                .setQueryParameters(List.of(new QueryParameter()
                        .setName(BigQueryMergeStatement.PARAMETER_DESTINATION)
                        .setParameterType(new QueryParameterType().setType("STRING"))
                        .setParameterValue(new QueryParameterValue().setValue(destination))));
        return new JobConfiguration()
                .setQuery(configuration)
                .setReservation(settings.reservation());
    }

    private static List<TableCell> firstRow(final Bigquery bigquery, final Job job) throws IOException {
        final GetQueryResultsResponse response = bigquery.jobs()
                .getQueryResults(job.getJobReference().getProjectId(), job.getJobReference().getJobId())
                .setLocation(job.getJobReference().getLocation())
                .execute();
        return response.getRows().getFirst().getF();
    }

    private static BigQueryMergeStatement.Contents contents(final List<TableCell> row) {
        final List<List<String>> keySets = new ArrayList<>();
        for(final String keySet : texts(row.get(2))) {
            final List<String> names = new ArrayList<>();
            final JsonArray array = JsonParser.parseString(keySet).getAsJsonArray();
            for(final JsonElement name : array) {
                names.add(unquote(name.getAsString()));
            }
            keySets.add(names);
        }
        return new BigQueryMergeStatement.Contents(
                number(row.get(0)),
                number(row.get(1)),
                keySets,
                texts(row.get(3)).stream().map(BigQueryChangeMerge::unquote).toList(),
                texts(row.get(4)).stream().map(BigQueryChangeMerge::unquote).toList());
    }

    // JSON_KEYS puts quotes around a name that holds a dot
    private static String unquote(final String name) {
        return name.length() > 1 && name.startsWith("\"") && name.endsWith("\"") ? name.substring(1, name.length() - 1) : name;
    }

    private static long number(final TableCell cell) {
        return Long.parseLong(cell.getV().toString());
    }

    private static List<String> texts(final TableCell cell) {
        final List<String> texts = new ArrayList<>();
        if(cell.getV() instanceof List<?> values) {
            for(final Object value : values) {
                texts.add(String.valueOf(((Map<?, ?>) value).get("v")));
            }
        }
        return texts;
    }

    /** The project the jobs run in: that of the jobs of BigQueryIO. */
    private static String jobProject(final PipelineOptions options) {
        final String project = options.as(BigQueryOptions.class).getBigQueryProject();
        return project != null ? project : options.as(GcpOptions.class).getProject();
    }

    private static class ToStagingRowDoFn extends DoFn<MElement, TableRow> {

        private final SerializableFunction<MElement, String> destinationFunction;

        ToStagingRowDoFn(final SerializableFunction<MElement, String> destinationFunction) {
            this.destinationFunction = destinationFunction;
        }

        @ProcessElement
        public void processElement(final ProcessContext c) {
            if(c.element() != null) {
                c.output(toStagingRow(c.element(), destinationFunction.apply(c.element())));
            }
        }
    }

    /** Outputs nothing: its output ends when its input has been processed. */
    private static class NothingDoFn<InputT, OutputT> extends DoFn<InputT, OutputT> {

        @ProcessElement
        public void processElement(final ProcessContext c) {
            // nothing
        }
    }

    private static class DestinationDoFn extends DoFn<TableRow, String> {

        @ProcessElement
        public void processElement(final ProcessContext c) {
            c.output((String) c.element().get(BigQueryMergeStatement.COLUMN_DESTINATION));
        }
    }

    private static class CreateStagingTableDoFn extends DoFn<String, String> {

        private final Settings settings;

        CreateStagingTableDoFn(final Settings settings) {
            this.settings = settings;
        }

        @ProcessElement
        public void processElement(final ProcessContext c) throws IOException {
            final TableReference reference = BigQueryUtil.getTableReference(c.element(), jobProject(c.getPipelineOptions()));
            final Table table = new Table()
                    .setTableReference(reference)
                    .setDescription("The changes a pipeline is merging. Deleted when it ends")
                    .setSchema(BigQueryMergeStatement.stagingSchema())
                    .setClustering(new Clustering().setFields(List.of(BigQueryMergeStatement.COLUMN_DESTINATION)))
                    .setExpirationTime(System.currentTimeMillis() + STAGING_EXPIRATION_MILLIS);
            if(settings.kmsKey() != null) {
                table.setEncryptionConfiguration(new EncryptionConfiguration().setKmsKeyName(settings.kmsKey()));
            }
            try {
                BigQueryUtil.getBigquery().tables()
                        .insert(reference.getProjectId(), reference.getDatasetId(), table)
                        .execute();
            } catch (final GoogleJsonResponseException e) {
                // made by an earlier attempt of this bundle
                if(e.getStatusCode() != 409) {
                    throw e;
                }
            }
            c.output(c.element());
        }
    }

    private static class MergeDoFn extends DoFn<String, MElement> {

        private final Settings settings;
        private transient Bigquery bigquery;

        MergeDoFn(final Settings settings) {
            this.settings = settings;
        }

        @Setup
        public void setup() {
            this.bigquery = BigQueryUtil.getBigquery();
        }

        @ProcessElement
        public void processElement(final ProcessContext c) throws IOException, InterruptedException {
            c.output(merge(bigquery, jobProject(c.getPipelineOptions()), settings, c.element()));
        }
    }

    private static class DeleteStagingTableDoFn extends DoFn<String, Void> {

        @ProcessElement
        public void processElement(final ProcessContext c) {
            final TableReference reference = BigQueryUtil.getTableReference(c.element(), jobProject(c.getPipelineOptions()));
            try {
                BigQueryUtil.deleteTable(reference.getProjectId(), reference.getDatasetId(), reference.getTableId());
            } catch (final RuntimeException e) {
                // the changes are merged, and the table expires
                LOG.warn("Failed to delete the staging table: {}", c.element(), e);
            }
        }
    }

}
