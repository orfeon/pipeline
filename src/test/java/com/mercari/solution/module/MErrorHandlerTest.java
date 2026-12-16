package com.mercari.solution.module;

import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.values.PCollection;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class MErrorHandlerTest {

    private final transient TestPipeline pipeline = TestPipeline.create().enableAbandonedNodeEnforcement(false);

    // The Beam IO builders are immutable, so apply must return a new instance with the
    // error handler attached. Returning the untouched input silently disables failure routing.
    @Test
    public void testApplyReturnsTransformWithErrorHandler() {
        final MErrorHandler errorHandler = MErrorHandler.dummy(pipeline);

        final FileIO.Write<Void, String> fileWrite = FileIO.<String>write().via(TextIO.sink());
        Assertions.assertNotSame(fileWrite, errorHandler.apply(fileWrite));

        final PubsubIO.Write<org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage> pubsubWrite = PubsubIO.writeMessages();
        Assertions.assertNotSame(pubsubWrite, errorHandler.apply(pubsubWrite));

        final PubsubIO.Read<org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage> pubsubRead = PubsubIO.readMessages();
        Assertions.assertNotSame(pubsubRead, errorHandler.apply(pubsubRead));

        final BigtableIO.Write bigtableWrite = BigtableIO.write();
        Assertions.assertNotSame(bigtableWrite, errorHandler.apply(bigtableWrite));

        final BigQueryIO.Write<com.google.api.services.bigquery.model.TableRow> bigqueryWrite = BigQueryIO.writeTableRows();
        Assertions.assertNotSame(bigqueryWrite, errorHandler.apply(bigqueryWrite));

        final BigQueryIO.TypedRead<com.google.api.services.bigquery.model.TableRow> bigqueryRead = BigQueryIO.readTableRows();
        Assertions.assertNotSame(bigqueryRead, errorHandler.apply(bigqueryRead));
    }

    @Test
    public void testEmptyHandlerReturnsSameInstance() {
        final MErrorHandler empty = MErrorHandler.empty();

        final FileIO.Write<Void, String> fileWrite = FileIO.<String>write().via(TextIO.sink());
        Assertions.assertSame(fileWrite, empty.apply(fileWrite));

        final PubsubIO.Write<org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage> pubsubWrite = PubsubIO.writeMessages();
        Assertions.assertSame(pubsubWrite, empty.apply(pubsubWrite));
    }

    // system.state counts the failure records of the steps its commit covers: the handler of the pipeline
    // keeps, by module, every failure collection that goes through the handler a module expands with.
    @Test
    public void testATrackingHandlerNotesWhatEachModuleRoutes() throws Exception {
        final MErrorHandler pipelineHandler = MErrorHandler.dummy(pipeline).tracking();
        final MErrorHandler first = pipelineHandler.recording(pipelineHandler.trackedOf("first"));
        final MErrorHandler second = pipelineHandler.recording(pipelineHandler.trackedOf("second"));

        // a collection the module adds itself
        final PCollection<BadRecord> own = pipeline
                .apply("Own", Create.empty(BadRecord.getCoder(pipeline)));
        first.addError(own);
        Assertions.assertEquals(List.of(own), pipelineHandler.getTracked().get("first"));
        Assertions.assertEquals(List.of(), pipelineHandler.getTracked().get("second"));

        // a collection a Beam IO adds when it expands with the handler it was given
        final FileIO.Write<Void, String> write = FileIO.<String>write()
                .via(TextIO.sink())
                .to("target/merrorhandler-test/tracking");
        pipeline
                .apply("Lines", Create.of("a", "b"))
                .apply("Write", second.apply(write));
        Assertions.assertFalse(pipelineHandler.getTracked().get("second").isEmpty());
        Assertions.assertEquals(List.of(own), pipelineHandler.getTracked().get("first"));
    }

    @Test
    public void testAHandlerThatDoesNotTrackNotesNothing() throws Exception {
        final MErrorHandler pipelineHandler = MErrorHandler.dummy(pipeline);
        Assertions.assertNull(pipelineHandler.trackedOf("first"));
        Assertions.assertSame(pipelineHandler, pipelineHandler.recording(pipelineHandler.trackedOf("first")));

        pipelineHandler.addError(pipeline.apply("Own", Create.empty(BadRecord.getCoder(pipeline))));
        Assertions.assertTrue(pipelineHandler.getTracked().isEmpty());
    }

}
