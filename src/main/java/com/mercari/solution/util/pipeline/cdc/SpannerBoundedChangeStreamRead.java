package com.mercari.solution.util.pipeline.cdc;

import com.google.cloud.Timestamp;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.ChangeStreamRecord;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.ChildPartition;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.ChildPartitionsRecord;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.DataChangeRecord;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.HeartbeatRecord;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Reads the changes a Spanner change stream recorded in a range of commit timestamps that is already in
 * the past, as a bounded collection. Unlike {@code SpannerIO.readChangeStream()}, whose output is
 * unbounded even with an end timestamp, it runs in a batch pipeline and needs no metadata table.
 *
 * <p>The range is cut into time slices that are read independently. For each slice the initial query (no
 * partition token) returns the partitions that are active at the start of the slice; each of them is read
 * up to the end of the slice, and so are the partitions it turns into: a partition that splits or merges
 * ends its own records with the tokens of its children and the timestamp they start at. A merged partition
 * is announced by every one of its parents, so only the parent with the smallest token reads it. A
 * partition that starts after the slice ends is found by the initial query of the next slice.</p>
 *
 * <p>Nothing has to wait for a parent to finish, as the range no longer changes, but the output has no
 * order: the {@code cdc} transform orders the changes of a key by their sequence.</p>
 *
 * <p>Every partition that a slice was told about must have been read by it exactly once. The check is an
 * (empty) branch of the output, so a step that waits for the output to be complete, such as the commit of
 * {@code system.state}, also waits for the check, and a gap fails the job instead of moving a position.</p>
 */
public class SpannerBoundedChangeStreamRead extends PTransform<PBegin, PCollection<DataChangeRecord>> {

    private static final Logger LOG = LoggerFactory.getLogger(SpannerBoundedChangeStreamRead.class);

    /** Above this the slices are more likely a mistake in the unit than an intention. */
    static final int MAX_SLICES = 10_000;

    private static final long MICROS_PER_SECOND = 1_000_000L;

    // what a token was seen as within a slice
    private static final int ANNOUNCED = 0;
    private static final int READ = 1;

    /** Runs one change stream query: {@code partitionToken} is null for the initial query. Both ends are inclusive. */
    public interface ChangeStreamQuery extends Serializable {
        void query(String partitionToken, Timestamp start, Timestamp end, Consumer<ChangeStreamRecord> consumer);
    }

    /** A time slice. Both ends are inclusive. */
    record Slice(int index, Timestamp start, Timestamp end) implements Serializable {}

    /** A partition to read in a slice, from {@code start} (at or after the start of the slice) to its end. */
    record PartitionRead(int slice, String token, Timestamp start, Timestamp end) implements Serializable {}

    private final ChangeStreamQuery query;
    private final List<Slice> slices;

    private SpannerBoundedChangeStreamRead(final ChangeStreamQuery query, final List<Slice> slices) {
        this.query = query;
        this.slices = slices;
    }

    /**
     * @param start inclusive
     * @param end exclusive. The range is empty when it equals {@code start}
     */
    public static SpannerBoundedChangeStreamRead of(
            final ChangeStreamQuery query, final Timestamp start, final Timestamp end, final Duration sliceDuration) {

        return new SpannerBoundedChangeStreamRead(query, slices(start, end, sliceDuration));
    }

    /** The exclusive end of a range whose last instant is {@code end}. */
    public static Timestamp exclusiveEnd(final Timestamp end) {
        return Timestamp.ofTimeMicroseconds(Math.addExact(
                Math.multiplyExact(end.getSeconds(), MICROS_PER_SECOND), end.getNanos() / 1_000 + 1));
    }

    /**
     * Cuts {@code [start, end)} into slices with inclusive ends. Commit timestamps have microsecond
     * precision, so the last one before {@code t} is at most {@code t - 1us}.
     */
    static List<Slice> slices(final Timestamp start, final Timestamp end, final Duration sliceDuration) {
        final long from = toMicrosCeil(start);
        final long until = toMicrosCeil(end);
        if(from > until) {
            throw new IllegalArgumentException("the start of the range: " + start + " is after its end: " + end);
        }
        final long step = sliceDuration.toNanos() / 1_000L;
        if(step < 1) {
            throw new IllegalArgumentException("the slice duration must be positive: " + sliceDuration);
        }
        final long count = Math.ceilDiv(until - from, step);
        if(count > MAX_SLICES) {
            throw new IllegalArgumentException("the range from " + start + " to " + end + " makes " + count
                    + " slices of " + sliceDuration + ", above the limit of " + MAX_SLICES + ": use a longer slice duration");
        }
        final List<Slice> slices = new ArrayList<>();
        for(long micros = from; micros < until; micros += step) {
            final long last = Math.min(micros + step, until) - 1;
            slices.add(new Slice(slices.size(), Timestamp.ofTimeMicroseconds(micros), Timestamp.ofTimeMicroseconds(last)));
        }
        return slices;
    }

    private static long toMicrosCeil(final Timestamp timestamp) {
        return Math.addExact(
                Math.multiplyExact(timestamp.getSeconds(), MICROS_PER_SECOND),
                Math.ceilDiv(timestamp.getNanos(), 1_000));
    }

    @Override
    public PCollection<DataChangeRecord> expand(final PBegin begin) {
        LOG.info("Reads the change stream in {} slices", slices.size());

        final TupleTag<PartitionRead> partitionTag = new TupleTag<>() {};
        final TupleTag<DataChangeRecord> recordTag = new TupleTag<>() {};
        final TupleTag<KV<String, Integer>> announcedTag = new TupleTag<>() {};
        final TupleTag<KV<String, Integer>> trackedTag = new TupleTag<>() {};

        final PCollectionTuple initial = begin
                .apply("Slices", Create.of(slices).withCoder(SerializableCoder.of(Slice.class)))
                .apply("ReshuffleSlices", Reshuffle.viaRandomKey())
                .apply("QueryInitialPartitions", ParDo
                        .of(new InitialPartitionsDoFn(query, announcedTag))
                        .withOutputTags(partitionTag, TupleTagList.of(announcedTag)));

        final PCollectionTuple read = initial.get(partitionTag)
                .setCoder(SerializableCoder.of(PartitionRead.class))
                .apply("ReshufflePartitions", Reshuffle.viaRandomKey())
                .apply("ReadPartitions", ParDo
                        .of(new ReadPartitionDoFn(query, trackedTag))
                        .withOutputTags(recordTag, TupleTagList.of(trackedTag)));

        final KvCoder<String, Integer> trackCoder = KvCoder.of(StringUtf8Coder.of(), VarIntCoder.of());
        final PCollection<DataChangeRecord> checked = PCollectionList
                .of(initial.get(announcedTag).setCoder(trackCoder))
                .and(read.get(trackedTag).setCoder(trackCoder))
                .apply("FlattenPartitionTracks", Flatten.pCollections())
                .apply("GroupByPartition", GroupByKey.create())
                .apply("CheckPartitions", ParDo.of(new CheckPartitionsDoFn()));

        return PCollectionList.of(read.get(recordTag)).and(checked)
                .apply("WithCheck", Flatten.pCollections());
    }

    private static String trackKey(final int slice, final String token) {
        return slice + ":" + token;
    }

    private static class InitialPartitionsDoFn extends DoFn<Slice, PartitionRead> {

        private final ChangeStreamQuery query;
        private final TupleTag<KV<String, Integer>> announcedTag;

        InitialPartitionsDoFn(final ChangeStreamQuery query, final TupleTag<KV<String, Integer>> announcedTag) {
            this.query = query;
            this.announcedTag = announcedTag;
        }

        @ProcessElement
        public void processElement(final ProcessContext c) {
            final Slice slice = c.element();
            final Map<String, PartitionRead> partitions = new LinkedHashMap<>();
            query.query(null, slice.start(), slice.end(), record -> {
                switch (record) {
                    case ChildPartitionsRecord children -> {
                        for(final ChildPartition child : children.getChildPartitions()) {
                            partitions.putIfAbsent(child.getToken(), new PartitionRead(
                                    slice.index(), child.getToken(), children.getStartTimestamp(), slice.end()));
                        }
                    }
                    case HeartbeatRecord ignored -> {}
                    default -> throw unexpected(record);
                }
            });
            if(partitions.isEmpty()) {
                // a change stream has partitions at any time: without one the slice would be skipped in silence
                throw new IllegalStateException("The change stream returned no partition for the slice from "
                        + slice.start() + " to " + slice.end());
            }
            for(final PartitionRead partition : partitions.values()) {
                c.output(announcedTag, KV.of(trackKey(slice.index(), partition.token()), ANNOUNCED));
                c.output(partition);
            }
        }
    }

    private static class ReadPartitionDoFn extends DoFn<PartitionRead, DataChangeRecord> {

        private static final Counter PARTITIONS = Metrics.counter("spanner_bounded_change_stream", "partitions");
        private static final Counter RECORDS = Metrics.counter("spanner_bounded_change_stream", "records");

        private final ChangeStreamQuery query;
        private final TupleTag<KV<String, Integer>> trackedTag;

        ReadPartitionDoFn(final ChangeStreamQuery query, final TupleTag<KV<String, Integer>> trackedTag) {
            this.query = query;
            this.trackedTag = trackedTag;
        }

        @ProcessElement
        public void processElement(final ProcessContext c) {
            final Deque<PartitionRead> partitions = new ArrayDeque<>();
            partitions.add(c.element());
            while(!partitions.isEmpty()) {
                final PartitionRead partition = partitions.poll();
                query.query(partition.token(), partition.start(), partition.end(), record -> {
                    switch (record) {
                        case DataChangeRecord change -> {
                            RECORDS.inc();
                            c.outputWithTimestamp(change, new Instant(change.getCommitTimestamp().toSqlTimestamp().getTime()));
                        }
                        case ChildPartitionsRecord children -> {
                            // children that start after the slice are found by the initial query of the next one
                            if(children.getStartTimestamp().compareTo(partition.end()) > 0) {
                                return;
                            }
                            for(final ChildPartition child : children.getChildPartitions()) {
                                c.output(trackedTag, KV.of(trackKey(partition.slice(), child.getToken()), ANNOUNCED));
                                if(isReader(partition.token(), child)) {
                                    partitions.add(new PartitionRead(
                                            partition.slice(), child.getToken(), children.getStartTimestamp(), partition.end()));
                                }
                            }
                        }
                        case HeartbeatRecord ignored -> {}
                        default -> throw unexpected(record);
                    }
                });
                PARTITIONS.inc();
                c.output(trackedTag, KV.of(trackKey(partition.slice(), partition.token()), READ));
            }
        }

        /** Whether the partition {@code token} is the one of the parents of {@code child} that reads it. */
        private static boolean isReader(final String token, final ChildPartition child) {
            return child.getParentTokens().isEmpty() || token.equals(Collections.min(child.getParentTokens()));
        }
    }

    /** Fails on a partition that was announced and not read, or read more than once. Outputs nothing. */
    private static class CheckPartitionsDoFn extends DoFn<KV<String, Iterable<Integer>>, DataChangeRecord> {

        @ProcessElement
        public void processElement(final ProcessContext c) {
            int read = 0;
            for(final Integer track : c.element().getValue()) {
                if(track == READ) {
                    read++;
                }
            }
            if(read != 1) {
                throw new IllegalStateException("The change stream was not read completely: the partition "
                        + c.element().getKey() + " (slice:token) was announced and read " + read
                        + " times instead of once, so changes are " + (read == 0 ? "missing from" : "duplicated in") + " the output");
            }
        }
    }

    private static IllegalStateException unexpected(final ChangeStreamRecord record) {
        return new IllegalStateException("Unexpected change stream record: " + record);
    }

}
