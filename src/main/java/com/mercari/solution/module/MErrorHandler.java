package com.mercari.solution.module;

import com.mercari.solution.config.Config;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.sql.SqlTransform;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.io.kafka.KafkaIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.errorhandling.ErrorHandler;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.POutput;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class MErrorHandler implements AutoCloseable, Serializable {

    private final ErrorHandler.BadRecordErrorHandler<?> errorHandler;

    /**
     * On the handler of the pipeline, when it tracks: the collections of failure records each module routed,
     * by module name. It is how the commit of system.state counts the records the steps it covers gave up on.
     */
    private transient Map<String, List<PCollection<BadRecord>>> tracked;

    /** On the handler a module expands with: where the collections it routes are noted, null when nowhere. */
    private transient List<PCollection<BadRecord>> recorded;

    private MErrorHandler(final ErrorHandler.BadRecordErrorHandler<?> errorHandler) {
        this.errorHandler = errorHandler;
    }

    /** Makes this handler, the one of the pipeline, keep the failure collections of every module. */
    public MErrorHandler tracking() {
        this.tracked = new LinkedHashMap<>();
        return this;
    }

    /** The failure collections the modules routed so far, by module name. Empty when this handler does not track. */
    public Map<String, List<PCollection<BadRecord>>> getTracked() {
        return tracked == null ? Map.of() : tracked;
    }

    /** Where a module's failure collections are noted, null when this handler does not track. */
    List<PCollection<BadRecord>> trackedOf(final String moduleName) {
        return tracked == null ? null : tracked.computeIfAbsent(moduleName, name -> new ArrayList<>());
    }

    /**
     * The same handler, noting in {@code recorded} every collection of failure records that is routed through
     * it: those a module adds itself, and those a Beam IO adds when it is given the handler. Closing the
     * result closes this handler.
     */
    MErrorHandler recording(final List<PCollection<BadRecord>> recorded) {
        if(recorded == null || errorHandler == null) {
            return this;
        }
        final MErrorHandler handler = new MErrorHandler(errorHandler);
        handler.recorded = recorded;
        return handler;
    }

    /** What a Beam IO is given: the handler itself, or one that also notes what the IO routes. */
    private ErrorHandler<BadRecord, ?> handler() {
        return recorded == null ? errorHandler : new Recording(errorHandler, recorded);
    }

    private static class Recording implements ErrorHandler<BadRecord, POutput> {

        private final ErrorHandler<BadRecord, ?> delegate;
        // collections are not serializable, and nothing is recorded once the pipeline is built
        private final transient List<PCollection<BadRecord>> recorded;

        Recording(final ErrorHandler<BadRecord, ?> delegate, final List<PCollection<BadRecord>> recorded) {
            this.delegate = delegate;
            this.recorded = recorded;
        }

        @Override
        public void addErrorCollection(final PCollection<BadRecord> errorCollection) {
            delegate.addErrorCollection(errorCollection);
            if(recorded != null && errorCollection != null) {
                recorded.add(errorCollection);
            }
        }

        @Override
        public boolean isClosed() {
            return delegate.isClosed();
        }

        @Override
        public POutput getOutput() {
            return delegate.getOutput();
        }

        @Override
        public void close() throws Exception {
            delegate.close();
        }

    }

    public static MErrorHandler of(final ErrorHandler.BadRecordErrorHandler<?> errorHandler) {
        return new MErrorHandler(errorHandler);
    }

    public static MErrorHandler empty() {
        return new MErrorHandler(null);
    }

    public static MErrorHandler dummy(Pipeline pipeline) {
        final ErrorHandler.BadRecordErrorHandler<?> badRecordErrorHandler = pipeline
                .registerBadRecordErrorHandler(new FailureSink.LogFailureSinks());
        return new MErrorHandler(badRecordErrorHandler);
    }

    public static MErrorHandler createPipelineErrorHandler(final Pipeline pipeline, final Config config) {
        if(config.getFailureSinks().isEmpty()) {
            return empty();
        }
        if(Optional.ofNullable(config.getSystem().getFailure().getFailFast()).orElse(false)) {
            return empty();
        }
        if(!config.getSystem().getFailure().getUnion()) {
            return empty();
        }
        return of(registerErrorHandler(pipeline, config));
    }

    private static ErrorHandler.BadRecordErrorHandler<?> registerErrorHandler(
            final Pipeline pipeline,
            final Config config) {

        if(config.getFailureSinks().isEmpty()) {
            return null;
        }
        final List<FailureSink> failureSinkList = getFailureSinks(config, pipeline.getOptions());
        final FailureSink.FailureSinks failureSinks = FailureSink.merge(failureSinkList);
        return pipeline.registerBadRecordErrorHandler(failureSinks);
    }

    private static List<FailureSink> getFailureSinks(Config config, PipelineOptions options) {
        return Optional
                .ofNullable(config.getFailureSinks())
                .map(l -> l.stream().map(ll -> FailureSink.create(ll, "pipeline", options)).toList())
                .orElseGet(ArrayList::new);
    }

    @Override
    public void close() {
        if(errorHandler != null && !errorHandler.isClosed()) {
            errorHandler.close();
        }
    }

    public boolean isEmpty() {
        return this.errorHandler == null;
    }

    public void addError(final PCollection<BadRecord> errorCollection) {
        if(this.errorHandler != null && errorCollection != null) {
            this.errorHandler.addErrorCollection(errorCollection);
            if(this.recorded != null) {
                this.recorded.add(errorCollection);
            }
        }
    }

    // The Beam IO builders are immutable: with*ErrorHandler returns a new instance,
    // so every apply must return it and callers must reassign.

    public <T> PubsubIO.Write<T> apply(final PubsubIO.Write<T> write) {
        if(this.errorHandler != null && write != null) {
            return write.withErrorHandler(handler());
        }
        return write;
    }

    public <T> PubsubIO.Read<T> apply(final PubsubIO.Read<T> read) {
        if(this.errorHandler != null && read != null) {
            return read.withErrorHandler(handler());
        }
        return read;
    }

    public <K,V> KafkaIO.Read<K,V> apply(final KafkaIO.Read<K,V> read) {
        if(this.errorHandler != null && read != null) {
            return read.withBadRecordErrorHandler(handler());
        }
        return read;
    }

    public <K,V> KafkaIO.Write<K,V> apply(final KafkaIO.Write<K,V> write) {
        if(this.errorHandler != null && write != null) {
            return write.withBadRecordErrorHandler(handler());
        }
        return write;
    }

    public BigtableIO.Write apply(final BigtableIO.Write write) {
        if(this.errorHandler != null && write != null) {
            return write.withErrorHandler(handler());
        }
        return write;
    }

    public <DestinationT, UserT> FileIO.Write<DestinationT, UserT> apply(final FileIO.Write<DestinationT, UserT> write) {
        if(this.errorHandler != null && write != null) {
            return write.withBadRecordErrorHandler(handler());
        }
        return write;
    }

    public <T> BigQueryIO.Write<T> apply(final BigQueryIO.Write<T> write) {
        if(this.errorHandler != null && write != null) {
            return write.withErrorHandler(handler());
        }
        return write;
    }

    public <T> BigQueryIO.TypedRead<T> apply(final BigQueryIO.TypedRead<T> read) {
        if(this.errorHandler != null && read != null) {
            return read.withErrorHandler(handler());
        }
        return read;
    }

    public SqlTransform apply(final SqlTransform transform) {
        if(this.errorHandler != null && transform != null) {
            //return transform.withErrorsTransformer(errorHandler);
        }
        return transform;
    }

}
