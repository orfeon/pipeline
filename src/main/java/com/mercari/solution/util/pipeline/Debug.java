package com.mercari.solution.util.pipeline;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.mercari.solution.module.*;
import com.mercari.solution.util.schema.AvroSchemaUtil;
import com.mercari.solution.util.schema.converter.AvroToElementConverter;
import com.mercari.solution.util.schema.converter.AvroToJsonConverter;
import com.mercari.solution.util.schema.converter.ElementToAvroConverter;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.DatumWriter;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;
import org.apache.beam.sdk.extensions.avro.io.AvroIO;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.WriteFilesResult;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.windowing.*;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.joda.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

public class Debug {

    private static final Logger LOG = LoggerFactory.getLogger(Debug.class);

    public static DebugTransform create(
            final Schema inputSchema,
            final String workDirPath,
            final String name,
            final boolean failFast,
            final MErrorHandler errorHandler) {

        return new DebugTransform(name, workDirPath, inputSchema, failFast, errorHandler);
    }

    public static class DebugTransform extends PTransform<PCollection<MElement>, WriteFilesResult<Void>> {

        private final String name;
        private final String workDirPath;
        private final Schema inputSchema;
        private final boolean failFast;
        final MErrorHandler errorHandler;

        private DebugTransform(
                final String name,
                final String workDirPath,
                final Schema inputSchema,
                final boolean failFast,
                final MErrorHandler errorHandler) {

            this.name = name;
            this.workDirPath = workDirPath;
            this.inputSchema = inputSchema;
            this.failFast = failFast;
            this.errorHandler = errorHandler;
        }

        @Override
        public WriteFilesResult<Void> expand(PCollection<MElement> input) {

            final String outputSinkDirPath = addDirPath(workDirPath, "outputs/" + name);
            final String tempSinkDirPath = addDirPath(workDirPath, "temp/" + name);
            final org.apache.avro.Schema outputAvroSchema = createOutputAvroSchema(inputSchema);

            writeAvroSchemaFile(outputSinkDirPath + "/schema.avro", outputAvroSchema);

            FileIO.Write<Void, GenericRecord> write = FileIO
                    .<GenericRecord>write()
                    .to(outputSinkDirPath)
                    .via(AvroIO.sink(outputAvroSchema))
                    .withTempDirectory(tempSinkDirPath);
            write = errorHandler.apply(write);

            final TupleTag<GenericRecord> outputTag = new TupleTag<>(){};
            final TupleTag<BadRecord> failureTag = new TupleTag<>(){};
            final PCollectionTuple formatted = input
                    .apply("Format", ParDo
                            .of(new FormatDoFn(name, inputSchema, failFast, failureTag))
                            .withOutputTags(outputTag, TupleTagList.of(failureTag)));
            errorHandler.addError(formatted.get(failureTag));

            PCollection<GenericRecord> records = formatted.get(outputTag)
                    .setCoder(AvroCoder.of(outputAvroSchema));

            if(OptionUtil.isUnbounded(input)) {
                records = records
                        .apply("Window", Window
                                .<GenericRecord>into(FixedWindows.of(Duration.standardSeconds(10L)))
                                .triggering(Repeatedly
                                        .forever(AfterFirst.of(
                                                AfterProcessingTime
                                                        .pastFirstElementInPane()
                                                        .plusDelayOf(Duration.standardSeconds(5)),
                                                AfterPane
                                                        .elementCountAtLeast(10))))
                                .withAllowedLateness(Duration.ZERO)
                                .discardingFiredPanes());
            }
            return records.apply("Write", write);
        }

        private static class FormatDoFn extends DoFn<MElement, GenericRecord> {

            private final String name;
            private final Schema schema;
            private final boolean failFast;
            private final TupleTag<BadRecord> failureTag;

            private transient org.apache.avro.Schema avroSchema;

            FormatDoFn(
                    final String name,
                    final Schema schema,
                    final boolean failFast,
                    final TupleTag<BadRecord> failureTag) {

                this.name = name;
                this.schema = schema;
                this.failFast = failFast;
                this.failureTag = failureTag;
            }

            @Setup
            public void setup() {
                this.schema.setup(DataType.AVRO);
                this.avroSchema = Debug.createOutputAvroSchema(schema);
            }

            @ProcessElement
            public void processElement(ProcessContext c) {
                final MElement input = c.element();
                if(input == null) {
                    return;
                }

                // Only the conversion is guarded: a failure of the output (or of a step fused
                // after it) is not this record's.
                final GenericRecord output;
                try {
                    long epochMillis = c.timestamp().getMillis();
                    if ((Long.MIN_VALUE / 1000) == epochMillis) {
                        epochMillis = 0;
                    }
                    final GenericRecord record = ElementToAvroConverter.convert(schema, input);
                    output = new GenericRecordBuilder(avroSchema)
                            .set("timestamp", epochMillis * 1000L)
                            .set("data", record)
                            .build();
                } catch (final Exception e) {
                    // Not swallowed: a record left out would make the debug output (and the count of
                    // its records) silently differ from what the step received. As in the other
                    // modules, failFast fails the run; otherwise the record goes to the failure sinks.
                    final String message = "debug sink: " + name
                            + " failed to convert a record to the output format";
                    final BadRecord badRecord = com.mercari.solution.module.Module.processError(
                            message, input, new IllegalStateException(message + ", cause: " + e, e), failFast);
                    c.output(failureTag, badRecord);
                    return;
                }
                c.output(output);
            }

        }
    }

    public static org.apache.avro.Schema createOutputAvroSchema(final Schema inputSchema) {
        return SchemaBuilder
                .record("DebugRecord")
                .fields()
                .name("timestamp").type(AvroSchemaUtil.REQUIRED_LOGICAL_TIMESTAMP_MICRO_TYPE).noDefault()
                .name("data").type(inputSchema.getAvroSchema()).noDefault()
                .endRecord();
    }

    public static JsonArray readDebugOutputs(final TempDirectory tempDirectory) {
        return readDebugOutputs(tempDirectory == null ? null : tempDirectory.getPath());
    }

    /** The outputs the debug sinks wrote under {@code workDir}: {@code [{name, records: [{timestamp, data}], schema}]}. */
    public static JsonArray readDebugOutputs(final Path workDir) {
        final JsonArray outputsArray = new JsonArray();
        if(workDir == null) {
            return outputsArray;
        }
        final Path outputDirPath = Path.of(addDirPath(workDir.toAbsolutePath().toString(),  "outputs/"));
        if(!outputDirPath.toFile().exists()) {
            LOG.info("no debug records");
            return outputsArray;
        }
        try (final Stream<Path> subDirs = Files.list(outputDirPath)) {
            subDirs.filter(Files::isDirectory)
                    .map(Debug::readWorkOutputs)
                    .forEach(outputsArray::add);
        } catch (IOException e) {
            LOG.error("Failed to workDir: {}", workDir, e);
        }
        return outputsArray;
    }

    private static JsonObject readWorkOutputs(Path subDir) {
        final JsonObject outputObject = new JsonObject();
        outputObject.addProperty("name", subDir.getFileName().toString());
        outputObject.add("records", readRecordsFromDir(subDir));
        final Path schemaPath = Path.of(addDirPath(subDir.toAbsolutePath().toString(), "schema.avro"));
        if(schemaPath.toFile().exists()) {
            final DatumReader<GenericRecord> datumReader = new GenericDatumReader<>();
            try(final InputStream is = new FileInputStream(schemaPath.toFile());
                final DataFileStream<GenericRecord> dataFileReader = new DataFileStream<>(is, datumReader)) {
                final org.apache.avro.Schema schema = dataFileReader.getSchema();
                final org.apache.avro.Schema.Field field = schema.getField("data");
                final List<Schema.Field> fields = AvroToElementConverter.convertFields(field.schema().getFields());
                outputObject.add("schema", Schema.of(fields).toJsonObject());
            } catch (Throwable e) {
                LOG.error("Failed to read output avro file: {}", schemaPath, e);
            }
        }
        return outputObject;
    }

    private static JsonArray readRecordsFromDir(Path dir) {
        final JsonArray dataArray = new JsonArray();
        final List<GenericRecord> records = new ArrayList<>();
        try (final Stream<Path> files = Files.list(dir).filter(Files::isRegularFile)) {
            files.flatMap(Debug::readRecordsFromFile).forEach(records::add);
        } catch (IOException e) {
            LOG.error("Failed to read directory: {}", dir, e);
        }
        records.stream()
                .sorted(Comparator.comparing((GenericRecord r) -> (Long) r.get("timestamp")).reversed())
                .map(AvroToJsonConverter::convertObject)
                .forEach(dataArray::add);
        return dataArray;
    }

    private static Stream<GenericRecord> readRecordsFromFile(Path file) {
        try {
            final byte[] bytes = Files.readAllBytes(file.toAbsolutePath());
            return AvroSchemaUtil.decodeFile(bytes).stream();
        } catch (IOException e) {
            LOG.error("Failed to read file: {}", file.getFileName(), e);
            return Stream.of();
        }
    }

    private static void writeAvroSchemaFile(
            final String path,
            final org.apache.avro.Schema schema) {
        final File file = new File(path);
        File parent = file.getParentFile();
        if (parent != null && !parent.exists()) {
            parent.mkdirs();
        }

        final DatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<>(schema);
        try (final DataFileWriter<GenericRecord> dataFileWriter = new DataFileWriter<>(datumWriter)) {
            dataFileWriter.create(schema, file);
        } catch (IOException e) {
            LOG.error("Failed to write avro schema file: {}", file, e);
        }
    }

    public static TempDirectory createTempDirectory(boolean dryRun) throws IOException {
        return new TempDirectory(dryRun);
    }

    public static class TempDirectory implements AutoCloseable {

        private final Path path;

        public TempDirectory(boolean dryRun) throws IOException {
            if(dryRun) {
                this.path = null;
            } else {
                this.path = Files.createTempDirectory("mercari-pipeline-");
            }
        }

        public Path getPath() {
            return path;
        }

        @Override
        public void close() {
            if(path == null) {
                return;
            }
            try(final Stream<Path> stream = Files.walk(path)) {
                final long count = stream
                        .sorted(Comparator.reverseOrder()) // DO NOT REMOVE. To ensure the order is maintained so that the parent file is not deleted first
                        .filter(p -> {
                            try {
                                Files.delete(p);
                                return true;
                            } catch (final IOException e) {
                                LOG.warn("Failed to delete file: {}", p, e);
                                return false;
                            }
                        })
                        .count();
                LOG.info("delete work files: {}", count);
            } catch (IOException e) {
                LOG.warn("Failed to walk directory for deletion: {}", path, e);
            }
        }
    }

    private static String addDirPath(String parent, String child) {
        if(parent == null) {
            return null;
        }
        if(child == null) {
            return parent;
        }
        if(parent.endsWith("/")) {
            return parent + child;
        } else {
            return parent + "/" + child;
        }
    }

}
