package com.mercari.solution.module.source;

import com.google.bigtable.v2.*;
import com.google.bigtable.v2.Row;
import com.google.cloud.bigtable.data.v2.models.*;
import com.google.gson.JsonElement;
import com.google.protobuf.ByteString;
import com.mercari.solution.module.*;
import com.mercari.solution.util.DateTimeUtil;
import com.mercari.solution.util.cloud.google.BigtableUtil;
import com.mercari.solution.util.schema.BigtableSchemaUtil;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableIO;
import org.apache.beam.sdk.io.range.ByteKeyRange;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.values.*;
import org.joda.time.Instant;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;


@Source.Module(name="bigtable", schema=true)
public class BigtableSource extends Source {

    static class Parameters implements Serializable {

        private String projectId;
        private String instanceId;
        private String tableId;

        // for batch
        private JsonElement filter;
        private JsonElement keyRange;
        private List<BigtableSchemaUtil.ColumnFamilyProperties> columns;
        private BigtableSchemaUtil.Format format;
        private BigtableSchemaUtil.CellEncoding encoding;
        private BigtableSchemaUtil.CellType cellType;
        private AdditionalFieldsParameters additionalFields;

        // additional fields
        private Boolean withRowKey;
        private Boolean withFirstTimestamp;
        private Boolean withLastTimestamp;
        private String rowKeyField;
        private String firstTimestampField;
        private String lastTimestampField;

        private OutputType outputType;

        // for changeStream
        private ChangeStreamParameter changeStream;

        // performance tuning
        private String appProfileId;
        private Integer maxBufferElementCount;

        private String emulatorHost;


        private void validate(final Mode mode) {

            // check required parameters filled
            final List<String> errorMessages = new ArrayList<>();

            if(this.projectId == null) {
                errorMessages.add("parameters.projectId must not be null");
            }
            if(this.instanceId == null) {
                errorMessages.add("parameters.instanceId must not be null");
            }
            if(this.tableId == null) {
                errorMessages.add("parameters.tableId must not be null");
            }

            if(Mode.changeDataCapture.equals(mode)) {
                if(changeStream == null) {
                    errorMessages.add("parameters.changeStream must not be null if mode is changeStream");
                } else {
                    errorMessages.addAll(changeStream.validate(this));
                }
            }

            if(encoding != null) {
                errorMessages.addAll(encoding.validateConflict(format, "parameters"));
            }
            if(columns != null) {
                for(int i=0; i<columns.size(); i++) {
                    errorMessages.addAll(columns.get(i).validate(i));
                }
            }

            if (!errorMessages.isEmpty()) {
                throw new IllegalModuleException(errorMessages);
            }
        }

        void setDefaults() {
            if(format == null && encoding != null && encoding.getFormat() != null) {
                format = encoding.getFormat();
            }
            if(format == null) {
                format = BigtableSchemaUtil.Format.bytes;
            }
            if(cellType == null) {
                cellType = BigtableSchemaUtil.CellType.last;
            }
            if(columns == null) {
                columns = new ArrayList<>();
            }
            for(var column : columns) {
                column.setDefaults(format, cellType);
            }
            if(withRowKey == null) {
                withRowKey = false;
            }
            if(withFirstTimestamp == null) {
                withFirstTimestamp = false;
            }
            if(withLastTimestamp == null) {
                withLastTimestamp = false;
            }
            if(rowKeyField == null) {
                rowKeyField = "row_key";
            }
            if(firstTimestampField == null) {
                firstTimestampField = "__firstTimestamp";
            }
            if(lastTimestampField == null) {
                lastTimestampField = "__lastTimestamp";
            }
            if(outputType == null) {
                outputType = OutputType.row;
            }
            if(changeStream != null) {
                changeStream.setDefaults(this);
            }
        }

        private void setup() {
            if(columns != null) {
                for(var column : columns) {
                    column.setupSource();
                }
            }
        }

        private static class AdditionalFieldsParameters implements Serializable {

            private String rowKey;
            private String firstTimestamp;
            private String lastTimestamp;

            private List<String> validate() {
                final List<String> errorMessages = new ArrayList<>();
                return errorMessages;
            }

            private void setDefaults() {

            }

        }

        private static class ChangeStreamParameter implements Serializable {

            private String changeStreamName;
            private String metadataProjectId;
            private String metadataInstanceId;
            private String metadataTableId;
            private String startTime;
            private Boolean createOrUpdateMetadataTable;
            private BigtableIO.ExistingPipelineOptions existingPipelineOptions;
            private String metadataTableAppProfileId;

            public List<String> validate(Parameters parentParameters) {
                final List<String> errorMessages = new ArrayList<>();
                if(this.changeStreamName == null) {
                    errorMessages.add("parameters.changeStream.changeStreamName must not be null");
                }
                return errorMessages;
            }

            public void setDefaults(Parameters parentParameters) {
                if(this.metadataProjectId == null) {
                    this.metadataProjectId = parentParameters.projectId;
                }
                if(this.metadataInstanceId == null) {
                    this.metadataInstanceId = parentParameters.instanceId;
                }
                // Without a metadataTableId Beam uses a table of its own. It must not default to the table that is
                // read: Beam would add its column families to it, and stream its own writes back as changes.
            }

        }

    }

    private enum OutputType {
        row,
        cell
    }

    @Override
    public MCollectionTuple expand(
            final PBegin begin,
            final MErrorHandler errorHandler) {

        final Parameters parameters = getParameters(Parameters.class);
        parameters.validate(getMode());
        parameters.setDefaults();
        parameters.setup();

        return switch (getMode()) {
            case batch -> expandBatch(begin, parameters, errorHandler);
            case changeDataCapture -> expandChangeStream(begin, parameters, errorHandler);
            default -> throw new IllegalModuleException("bigtable source does not support mode: " + getMode());
        };
    }

    private MCollectionTuple expandBatch(
            final PBegin begin,
            final Parameters parameters,
            final MErrorHandler errorHandler) {

        final BigtableIO.Read read = createRead(parameters);
        final PCollection<com.google.bigtable.v2.Row> rows = begin
                .apply("Read", read);

        final TupleTag<MElement> outputTag = new TupleTag<>() {};
        final TupleTag<BadRecord> failuresTag = new TupleTag<>() {};

        final Schema outputSchema;
        final PCollectionTuple outputs;
        switch (parameters.outputType) {
            case row -> {
                final Schema.Builder builder;
                if(parameters.columns.isEmpty()) {
                    builder = Schema.builder();
                } else {
                    builder = Schema.builder(BigtableSchemaUtil.createSchema(parameters.columns));
                }
                if(parameters.withRowKey) {
                    builder.withField(parameters.rowKeyField, Schema.FieldType.STRING);
                }
                if(parameters.withFirstTimestamp) {
                    builder.withField(parameters.firstTimestampField, Schema.FieldType.TIMESTAMP);
                }
                if(parameters.withLastTimestamp) {
                    builder.withField(parameters.lastTimestampField, Schema.FieldType.TIMESTAMP);
                }
                outputSchema = builder.build();
                outputs = rows
                        .apply("ConvertToRow", ParDo
                                .of(new RowToRowElementDoFn(
                                        parameters, getTimestampAttribute(), getLoggings(), getFailFast(), failuresTag))
                                .withOutputTags(outputTag, TupleTagList.of(failuresTag)));
            }
            case cell -> {
                outputSchema = Schema.of(BigtableSchemaUtil.createCellAvroSchema());
                outputs = rows
                        .apply("ConvertToCells", ParDo
                                .of(new RowToCellElementDoFn(getLoggings(), getFailFast(), failuresTag))
                        .withOutputTags(outputTag, TupleTagList.of(failuresTag)));
            }
            default -> throw new IllegalModuleException("Not supported bigtable source output type: " + parameters.outputType);
        }

        errorHandler.addError(outputs.get(failuresTag));

        return MCollectionTuple
                .of(outputs.get(outputTag), outputSchema);
    }

    private MCollectionTuple expandChangeStream(
            final PBegin begin,
            final Parameters parameters,
            final MErrorHandler errorHandler) {

        final PCollection<KV<ByteString, ChangeStreamMutation>> mutations = begin
                .apply("ReadChangeStream", createReadChangeStreams(parameters));
        return convertChangeStream(mutations, parameters, errorHandler);
    }

    MCollectionTuple convertChangeStream(
            final PCollection<KV<ByteString, ChangeStreamMutation>> mutations,
            final Parameters parameters,
            final MErrorHandler errorHandler) {

        final Schema outputSchema = BigtableSchemaUtil.createChangeRecordMutationSchema();

        final TupleTag<MElement> outputTag = new TupleTag<>() {};
        final TupleTag<BadRecord> failuresTag = new TupleTag<>() {};

        final PCollectionTuple outputs = mutations
                .apply("ConvertToElement", ParDo
                        .of(new ChangeStreamToElementDoFn(parameters, outputSchema, getFailFast(), failuresTag))
                        .withOutputTags(outputTag, TupleTagList.of(failuresTag)));

        errorHandler.addError(outputs.get(failuresTag));

        return MCollectionTuple.of(outputs.get(outputTag), outputSchema);
    }

    private static BigtableIO.Read createRead(final Parameters parameters) {

        BigtableIO.Read read = BigtableIO.read()
                .withProjectId(parameters.projectId)
                .withInstanceId(parameters.instanceId)
                .withTableId(parameters.tableId);

        if(parameters.appProfileId != null) {
            read = read.withAppProfileId(parameters.appProfileId);
        }
        if(parameters.maxBufferElementCount != null) {
            read = read.withMaxBufferElementCount(parameters.maxBufferElementCount);
        }

        if(parameters.keyRange != null && !parameters.keyRange.isJsonNull()) {
            final List<ByteKeyRange> keyRanges = BigtableUtil.createKeyRanges(parameters.keyRange);
            read = read.withKeyRanges(keyRanges);
        }
        if(parameters.filter != null && !parameters.filter.isJsonNull()) {
            final RowFilter rowFilter = BigtableUtil.createRowFilter(parameters.filter);
            read = read.withRowFilter(rowFilter);
        }

        final String emulatorHost = Optional
                .ofNullable(parameters.emulatorHost)
                .orElseGet(BigtableUtil::getEmulatorHost);
        if(emulatorHost != null) {
            read = read.withEmulator(emulatorHost);
        }

        return read;
    }

    static BigtableIO.ReadChangeStream createReadChangeStreams(
            final Parameters parameters) {

        BigtableIO.ReadChangeStream readChangeStream = BigtableIO.readChangeStream()
                .withProjectId(parameters.projectId)
                .withInstanceId(parameters.instanceId)
                .withTableId(parameters.tableId)
                // Beam falls back to the same profile when it expands the read, but fails without one when it validates it
                .withAppProfileId(Optional.ofNullable(parameters.appProfileId).orElse("default"))
                .withChangeStreamName(parameters.changeStream.changeStreamName)
                .withMetadataTableProjectId(parameters.changeStream.metadataProjectId)
                .withMetadataTableInstanceId(parameters.changeStream.metadataInstanceId)
                .withMetadataTableTableId(parameters.changeStream.metadataTableId);

        if(parameters.changeStream.startTime != null) {
            readChangeStream = readChangeStream.withStartTime(DateTimeUtil.toJodaInstant(parameters.changeStream.startTime));
        }
        if(parameters.changeStream.createOrUpdateMetadataTable != null) {
            readChangeStream = readChangeStream.withCreateOrUpdateMetadataTable(parameters.changeStream.createOrUpdateMetadataTable);
        }
        if(parameters.changeStream.metadataTableAppProfileId != null) {
            readChangeStream = readChangeStream.withMetadataTableAppProfileId(parameters.changeStream.metadataTableAppProfileId);
        }
        if(parameters.changeStream.existingPipelineOptions != null) {
            readChangeStream = readChangeStream.withExistingPipelineOptions(parameters.changeStream.existingPipelineOptions);
        }

        return readChangeStream;
    }

    private static class RowToRowElementDoFn extends DoFn<Row, MElement> {

        private final Map<String, BigtableSchemaUtil.ColumnFamilyProperties> columns;
        private final String timestampAttribute;

        private final Boolean withFirstTimestamp;
        private final Boolean withLastTimestamp;
        private final String rowKeyField;
        private final String firstTimestampField;
        private final String lastTimestampField;

        private final Map<String,Logging> logs;
        private final Boolean failFast;
        private final TupleTag<BadRecord> failureTag;

        RowToRowElementDoFn(
                final Parameters parameters,
                final String timestampAttribute,
                final List<Logging> loggings,
                final Boolean failFast,
                final TupleTag<BadRecord> failureTag) {

            this.columns = BigtableSchemaUtil.toMap(parameters.columns);
            this.timestampAttribute = timestampAttribute;

            this.withFirstTimestamp = parameters.withFirstTimestamp;
            this.withLastTimestamp = parameters.withLastTimestamp;
            this.rowKeyField = parameters.rowKeyField;
            this.firstTimestampField = parameters.firstTimestampField;
            this.lastTimestampField = parameters.lastTimestampField;

            this.logs = Logging.map(loggings);
            this.failFast = failFast;
            this.failureTag = failureTag;
        }

        @Setup
        public void setup() {
            for(var kv : columns.entrySet()) {
                kv.getValue().setupSource();
            }
        }

        @ProcessElement
        public void processElement(ProcessContext c) {
            final Row input = c.element();
            if(input == null) {
                return;
            }

            try {
                final Map<String, Object> primitiveValues = BigtableSchemaUtil.toPrimitiveValues(input, columns);
                primitiveValues.put(rowKeyField, input.getKey().toStringUtf8());
                if (withFirstTimestamp || withLastTimestamp) {
                    final KV<Long, Long> timestamps = BigtableSchemaUtil.getRowMinMaxTimestamps(input);
                    primitiveValues.put(firstTimestampField, timestamps.getKey());
                    primitiveValues.put(lastTimestampField, timestamps.getValue());
                }

                if (timestampAttribute != null) {
                    if (!primitiveValues.containsKey(timestampAttribute)) {
                        throw new RuntimeException("timestampAttribute does not exists in values: " + primitiveValues);
                    }
                    final Instant timestamp = Instant.ofEpochMilli((Long) primitiveValues.get(timestampAttribute) / 1000L);
                    final MElement output = MElement.of(primitiveValues, timestamp);
                    c.outputWithTimestamp(output, timestamp);
                    Logging.log(LOG, logs, "output", output);
                } else {
                    final MElement output = MElement.of(primitiveValues, c.timestamp());
                    c.output(output);
                    Logging.log(LOG, logs, "output", output);
                }
            } catch (final Throwable e) {
                final Map<String, Object> values = new HashMap<>();
                values.put("row", input.toString());
                final BadRecord badRecord = processError("Failed to convert from bigtable row to element", values, e, failFast);
                c.output(failureTag, badRecord);
            }
        }
    }

    private static class RowToCellElementDoFn extends DoFn<Row, MElement> {

        private final Map<String, Logging> logs;
        private final Boolean failFast;
        private final TupleTag<BadRecord> failureTag;

        private transient org.apache.avro.Schema outputSchema;

        RowToCellElementDoFn(
                final List<Logging> loggings,
                final Boolean failFast,
                final TupleTag<BadRecord> failureTag) {

            this.logs = Logging.map(loggings);
            this.failFast = failFast;
            this.failureTag = failureTag;
        }

        @Setup
        public void setup() {
            this.outputSchema = BigtableSchemaUtil.createCellAvroSchema();
        }

        @ProcessElement
        public void processElement(ProcessContext c) {
            final Row input = c.element();
            if(input == null) {
                return;
            }

            try {
                final ByteString rowKey = input.getKey();
                for (final Family family : input.getFamiliesList()) {
                    final String familyName = family.getName();
                    for (final Column column : family.getColumnsList()) {
                        final ByteString qualifier = column.getQualifier();
                        for (final Cell cell : column.getCellsList()) {
                            final GenericRecord record = new GenericRecordBuilder(outputSchema)
                                    .set("rowKey", rowKey.toStringUtf8())
                                    .set("family", familyName)
                                    .set("qualifier", qualifier.toStringUtf8())
                                    .set("value", cell.getValue().asReadOnlyByteBuffer())
                                    .set("timestamp", cell.getTimestampMicros())
                                    .build();
                            final Instant timestamp = Instant.ofEpochMilli(cell.getTimestampMicros() / 1000L);
                            final MElement element = MElement.of(record, timestamp);
                            c.outputWithTimestamp(element, timestamp);

                            Logging.log(LOG, logs, "output", element);
                        }
                    }
                }
            } catch (final Throwable e) {
                final Map<String, Object> values = new HashMap<>();
                values.put("row", input.toString());
                final BadRecord badRecord = processError("Failed to convert from bigtable cells to element", values, e, failFast);
                c.output(failureTag, badRecord);
            }
        }
    }

    private static class ChangeStreamToElementDoFn extends DoFn<KV<ByteString, ChangeStreamMutation>, MElement> {

        private final String instanceId;
        private final String tableId;
        private final Schema outputSchema;
        private final Boolean failFast;
        private final TupleTag<BadRecord> failureTag;

        ChangeStreamToElementDoFn(
                final Parameters parameters,
                final Schema outputSchema,
                final Boolean failFast,
                final TupleTag<BadRecord> failureTag) {

            this.instanceId = parameters.instanceId;
            this.tableId = parameters.tableId;
            this.outputSchema = outputSchema;
            this.failFast = failFast;
            this.failureTag = failureTag;
        }

        @Setup
        public void setup() {
            outputSchema.setup(DataType.AVRO);
        }

        @ProcessElement
        public void processElement(ProcessContext c) {
            final KV<ByteString, ChangeStreamMutation> kv = c.element();
            if(kv == null || kv.getKey() == null || kv.getValue() == null) {
                return;
            }

            final ChangeStreamMutation mutation = kv.getValue();
            // Beam reads every change with the event time 0, but moves the watermark with the stream: without the
            // time of the change, each window behind this source would drop the changes as late data.
            final Instant timestamp = DateTimeUtil.toJodaInstant(mutation.getCommitTime());

            final List<MElement> outputs;
            try {
                outputs = BigtableSchemaUtil
                        .convert(mutation, instanceId, tableId, timestamp)
                        .stream()
                        .map(output -> output.convert(outputSchema, DataType.AVRO))
                        .toList();
            } catch (final Throwable e) {
                final Map<String, Object> values = Map.of("rowKey", kv.getKey().toStringUtf8());
                final BadRecord badRecord = processError("Failed to convert from bigtable change record to element", values, e, failFast);
                c.outputWithTimestamp(failureTag, badRecord, timestamp);
                return;
            }

            // only when all of them are converted: a mutation is either output as a whole or a failure
            outputs.forEach(output -> c.outputWithTimestamp(output, timestamp));
        }
    }

}
