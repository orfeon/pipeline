package com.mercari.solution.util.pipeline.cdc;

import com.google.cloud.Timestamp;
import com.mercari.solution.util.pipeline.cdc.SpannerBoundedChangeStreamRead.ChangeStreamQuery;
import com.mercari.solution.util.pipeline.cdc.SpannerBoundedChangeStreamRead.Slice;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.ChangeStreamRecord;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.ChildPartition;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.ChildPartitionsRecord;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.DataChangeRecord;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.ModType;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.ValueCaptureType;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PValue;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

public class SpannerBoundedChangeStreamReadTest {

    /** A partition alive over {@code [start, end)} in microseconds, with a change at every one of them. */
    private record Partition(String token, long start, long end, List<String> parents) implements java.io.Serializable {
        static Partition of(final String token, final long start, final long end, final String... parents) {
            return new Partition(token, start, end, Arrays.asList(parents));
        }
    }

    /**
     * A change stream in memory. {@code silent} holds "parent>child" pairs: a parent that does not announce
     * that child, which a real stream never does.
     */
    private record FakeChangeStream(List<Partition> partitions, List<String> silent) implements ChangeStreamQuery {

        @Override
        public void query(final String token, final Timestamp start, final Timestamp end, final Consumer<ChangeStreamRecord> consumer) {
            final long from = micros(start);
            final long to = micros(end);
            if(token == null) {
                for(final Partition p : partitions) {
                    if(p.start <= from && from < p.end) {
                        consumer.accept(children(start, new ChildPartition(p.token, new HashSet<>())));
                    }
                }
                return;
            }
            final Partition partition = partitions.stream().filter(p -> p.token.equals(token)).findFirst().orElseThrow();
            Assertions.assertTrue(partition.start <= from && from < partition.end, "out of range: " + token + " at " + from);
            for(long t = from; t <= to && t < partition.end; t++) {
                consumer.accept(change(token, t));
            }
            if(partition.end <= to) {
                for(final Partition p : partitions) {
                    if(p.parents.contains(token) && !silent.contains(token + ">" + p.token)) {
                        consumer.accept(children(at(p.start), new ChildPartition(p.token, new HashSet<>(p.parents))));
                    }
                }
            }
        }
    }

    // a splits into b and c at 10, b, c and d merge into e at 20, e splits into f and g at 30
    private static final List<Partition> PARTITIONS = List.of(
            Partition.of("a", 0, 10),
            Partition.of("d", 0, 20),
            Partition.of("b", 10, 20, "a"),
            Partition.of("c", 10, 20, "a"),
            Partition.of("e", 20, 30, "b", "c", "d"),
            Partition.of("f", 30, 1000, "e"),
            Partition.of("g", 30, 1000, "e"));

    private static Timestamp at(final long micros) {
        return Timestamp.ofTimeMicroseconds(micros);
    }

    private static long micros(final Timestamp timestamp) {
        return timestamp.getSeconds() * 1_000_000L + timestamp.getNanos() / 1_000;
    }

    private static ChildPartitionsRecord children(final Timestamp start, final ChildPartition child) {
        return new ChildPartitionsRecord(start, "0", List.of(child), null);
    }

    private static DataChangeRecord change(final String token, final long micros) {
        return new DataChangeRecord(
                token, at(micros), "tx", true, "0", "T", List.of(), List.of(),
                ModType.INSERT, ValueCaptureType.NEW_ROW, 1, 1, "", false, null);
    }

    private static List<String> expected(final long from, final long until) {
        final List<String> expected = new ArrayList<>();
        for(final Partition p : PARTITIONS) {
            for(long t = Math.max(from, p.start); t < Math.min(until, p.end); t++) {
                expected.add(p.token + "@" + t);
            }
        }
        return expected;
    }

    private static PCollection<DataChangeRecord> read(
            final Pipeline pipeline, final ChangeStreamQuery query, final long from, final long until, final long sliceMicros) {

        return pipeline.apply("Read", SpannerBoundedChangeStreamRead.of(
                query, at(from), at(until), Duration.ofNanos(sliceMicros * 1_000)));
    }

    private static PCollection<String> texts(final PCollection<DataChangeRecord> records) {
        return records.apply("ToText", MapElements.into(TypeDescriptors.strings())
                .via(r -> r.getPartitionToken() + "@" + micros(r.getCommitTimestamp())));
    }

    private static TestPipeline createPipeline() {
        return TestPipeline.create().enableAbandonedNodeEnforcement(false);
    }

    /** Slices that start before, on and after every split and merge, down to one per microsecond. */
    @Test
    public void testReadsEveryChangeOnceWhateverTheSlices() {
        for(final long sliceMicros : new long[]{1000, 20, 10, 9, 7, 3, 1}) {
            for(final long from : new long[]{0, 5, 10, 11}) {
                final TestPipeline pipeline = createPipeline();
                final PCollection<DataChangeRecord> records = read(
                        pipeline, new FakeChangeStream(PARTITIONS, List.of()), from, 45, sliceMicros);
                Assertions.assertEquals(PCollection.IsBounded.BOUNDED, records.isBounded());
                PAssert.that("slice: " + sliceMicros + ", from: " + from, texts(records))
                        .containsInAnyOrder(expected(from, 45));
                pipeline.run().waitUntilFinish();
            }
        }
    }

    @Test
    public void testEmptyRange() {
        final TestPipeline pipeline = createPipeline();
        PAssert.that(texts(read(pipeline, new FakeChangeStream(PARTITIONS, List.of()), 5, 5, 10))).empty();
        pipeline.run().waitUntilFinish();
    }

    /**
     * The merged partition e is read by its parent b, which here does not announce it: the two others do, so
     * the gap is known and the job fails.
     */
    @Test
    public void testMissedPartitionFails() {
        final TestPipeline pipeline = createPipeline();
        read(pipeline, new FakeChangeStream(PARTITIONS, List.of("b>e")), 0, 45, 1000);
        final RuntimeException e = Assertions.assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish());
        Assertions.assertTrue(e.getMessage().contains("partition 0:e"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("missing from"), e.getMessage());
    }

    /**
     * The output is complete only when the check is: a step that waits for it (the commit of system.state)
     * cannot run before a gap is found. Tested on the graph, as a run that fails says nothing about the order.
     */
    @Test
    public void testOutputDependsOnTheCheck() {
        final TestPipeline pipeline = createPipeline();
        final PCollection<DataChangeRecord> records = read(pipeline, new FakeChangeStream(PARTITIONS, List.of()), 0, 45, 1000);

        final Map<PValue, TransformHierarchy.Node> producers = new HashMap<>();
        pipeline.traverseTopologically(new Pipeline.PipelineVisitor.Defaults() {
            @Override
            public void visitPrimitiveTransform(final TransformHierarchy.Node node) {
                node.getOutputs().values().forEach(output -> producers.put(output, node));
            }
        });
        final Set<String> upstream = new HashSet<>();
        final Deque<PValue> values = new ArrayDeque<>(List.of(records));
        while(!values.isEmpty()) {
            final TransformHierarchy.Node producer = producers.get(values.poll());
            if(producer != null && upstream.add(producer.getFullName())) {
                values.addAll(producer.getInputs().values());
            }
        }
        Assertions.assertTrue(upstream.stream().anyMatch(name -> name.contains("CheckPartitions")), "upstream: " + upstream);
    }

    /** A partition that both the initial query and a parent return would be read twice. */
    @Test
    public void testPartitionReadTwiceFails() {
        final List<Partition> partitions = List.of(Partition.of("a", 0, 10), Partition.of("b", 0, 1000, "a"));
        final TestPipeline pipeline = createPipeline();
        read(pipeline, new FakeChangeStream(partitions, List.of()), 0, 45, 1000);
        final RuntimeException e = Assertions.assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish());
        Assertions.assertTrue(e.getMessage().contains("duplicated in"), e.getMessage());
    }

    @Test
    public void testNoPartitionFails() {
        final TestPipeline pipeline = createPipeline();
        read(pipeline, new FakeChangeStream(List.of(), List.of()), 0, 45, 1000);
        final RuntimeException e = Assertions.assertThrows(RuntimeException.class, () -> pipeline.run().waitUntilFinish());
        Assertions.assertTrue(e.getMessage().contains("returned no partition"), e.getMessage());
    }

    @Test
    public void testSlices() {
        Assertions.assertEquals(
                List.of(new Slice(0, at(0), at(9)), new Slice(1, at(10), at(19)), new Slice(2, at(20), at(24))),
                SpannerBoundedChangeStreamRead.slices(at(0), at(25), Duration.ofNanos(10_000)));
        Assertions.assertEquals(
                List.of(new Slice(0, at(0), at(9)), new Slice(1, at(10), at(19))),
                SpannerBoundedChangeStreamRead.slices(at(0), at(20), Duration.ofNanos(10_000)));
        Assertions.assertEquals(List.of(), SpannerBoundedChangeStreamRead.slices(at(7), at(7), Duration.ofHours(1)));

        Assertions.assertThrows(IllegalArgumentException.class,
                () -> SpannerBoundedChangeStreamRead.slices(at(8), at(7), Duration.ofHours(1)));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> SpannerBoundedChangeStreamRead.slices(at(0), at(7), Duration.ZERO));
        final IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> SpannerBoundedChangeStreamRead.slices(at(0), at(1_000_000_000L), Duration.ofMillis(1)));
        Assertions.assertTrue(e.getMessage().contains("longer slice duration"), e.getMessage());
    }

    /** Consecutive ranges meet without a gap or an overlap, also when a boundary is finer than a microsecond. */
    @Test
    public void testConsecutiveRangesMeet() {
        final Timestamp boundary = Timestamp.ofTimeSecondsAndNanos(0, 10_500);
        final Slice before = SpannerBoundedChangeStreamRead.slices(at(0), boundary, Duration.ofHours(1)).getLast();
        final Slice after = SpannerBoundedChangeStreamRead.slices(boundary, at(20), Duration.ofHours(1)).getFirst();
        Assertions.assertEquals(at(10), before.end());
        Assertions.assertEquals(at(11), after.start());

        Assertions.assertEquals(at(11), SpannerBoundedChangeStreamRead.exclusiveEnd(at(10)));
        Assertions.assertEquals(at(11), SpannerBoundedChangeStreamRead.exclusiveEnd(boundary));
    }

}
