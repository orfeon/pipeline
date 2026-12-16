package com.mercari.solution.module;

import com.google.gson.JsonObject;
import com.mercari.solution.config.State;
import com.mercari.solution.module.action.ActionResult;
import com.mercari.solution.util.cloud.VersionedObjectStore;
import com.mercari.solution.util.coder.ElementCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.Wait;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.windowing.DefaultTrigger;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionView;
import org.joda.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The step that commits the positions of {@code system.state} (docs/design/incremental-state.md §3.2, §3.4):
 * once, after the steps {@code state.waits} names have completed, it writes the store object with every
 * cursor at its {@code until}, on the condition that the object is still at the generation the config load
 * read.
 * <p>
 * It has to be a step of the pipeline and not something the launching process does after the run: on
 * Dataflow that process returns right after submission. The topology is the one of an action with
 * {@code trigger: once} — a seed element gated by {@code Wait.on} — and the result is the same envelope
 * record, so that another step can wait on the commit as on any action.
 * <p>
 * Outcomes:
 * <ul>
 *   <li>The object is at the expected generation: it is written ({@code state: DONE}).</li>
 *   <li>It is not, and holds this run's id: an earlier attempt of this step wrote it and the answer was lost
 *       (a retried request, a retried bundle). Nothing is written ({@code state: DONE}).</li>
 *   <li>It is not, and holds another run: that run committed while this one was running. The step fails and
 *       the job with it; the position neither moves back nor skips a range.</li>
 *   <li>A step the commit covers routed records to the failure sinks: the step fails and the job with it,
 *       unless the state says {@code onFailures: commit}. Those records did not reach their destination, and
 *       the next run would not read them again.</li>
 *   <li>No cursor moved (every range is empty), or the state does not commit ({@code commit: false}): nothing
 *       is written ({@code state: SKIPPED}), so that the object's generation changes only when a position
 *       does.</li>
 * </ul>
 * A failed commit always fails the job: there is no {@code failFast: false} for it.
 */
public class StateCommit extends PTransform<PBegin, PCollection<MElement>> {

    private static final Logger LOG = LoggerFactory.getLogger(StateCommit.class);

    static final String SERVICE = "state";
    static final String OPERATION = "commit";

    // a failed request is tried again here: not every runner retries a failed bundle
    private static final int WRITE_ATTEMPTS = 3;
    private static final long BACKOFF_MILLIS = 1000L;

    private final State state;
    private final String jobName;
    private final transient List<PCollection<?>> waits;
    private final transient Map<String, List<PCollection<BadRecord>>> failures;

    /**
     * @param waits    the results of the steps {@code state.waits} names
     * @param failures the collections of failure records routed by the steps the commit covers (the named
     *                 ones and those upstream of them), by step name; empty when none of them routes any
     */
    public StateCommit(
            final State state,
            final String jobName,
            final List<PCollection<?>> waits,
            final Map<String, List<PCollection<BadRecord>>> failures) {

        this.state = state;
        this.jobName = jobName;
        this.waits = waits;
        this.failures = failures;
    }

    public static Schema createOutputSchema() {
        return ActionResult.createOutputSchema();
    }

    @Override
    public PCollection<MElement> expand(final PBegin begin) {
        final Schema seedSchema = MElement.dummySchema();
        PCollection<MElement> seed = begin
                .apply("Seed", Create
                        .of("")
                        .withCoder(StringUtf8Coder.of()))
                .apply("ToElement", ParDo.of(new SeedDoFn()))
                .setCoder(ElementCoder.of(seedSchema));
        if(!waits.isEmpty()) {
            seed = seed
                    .apply("Wait", Wait.on(waits))
                    .setCoder(ElementCoder.of(seedSchema));
        }

        // The records the covered steps gave up on, counted by step. As a side input, the count is complete
        // before the commit runs: the commit waits for the failure collections as it waits for the results.
        final PCollectionView<Map<String, Long>> failureCounts = countFailures();
        final CommitDoFn commit = new CommitDoFn(state, jobName, failureCounts);
        return seed
                .apply("Commit", failureCounts == null
                        ? ParDo.of(commit)
                        : ParDo.of(commit).withSideInputs(failureCounts))
                .setCoder(ElementCoder.of(createOutputSchema()));
    }

    private PCollectionView<Map<String, Long>> countFailures() {
        if(failures == null || failures.isEmpty()) {
            return null;
        }
        final List<PCollection<String>> steps = new ArrayList<>();
        for(final Map.Entry<String, List<PCollection<BadRecord>>> entry : failures.entrySet()) {
            int index = 0;
            for(final PCollection<BadRecord> collection : entry.getValue()) {
                final String name = "Failures." + entry.getKey() + "." + index++;
                steps.add(collection
                        .apply(name, ParDo.of(new StepNameDoFn(entry.getKey())))
                        .setCoder(StringUtf8Coder.of())
                        // Counted once, at the end, whatever windows and trigger the step works in. A trigger
                        // is kept by a change of windows: left as it is, collections of different steps could
                        // not be flattened, and one that fires more than once would count a step in pieces.
                        .apply(name + ".Global", Window.<String>into(new GlobalWindows())
                                .triggering(DefaultTrigger.of())
                                .discardingFiredPanes()
                                .withAllowedLateness(Duration.ZERO)));
            }
        }
        if(steps.isEmpty()) {
            return null;
        }
        return PCollectionList.of(steps)
                .apply("Failures", Flatten.pCollections())
                .apply("CountFailures", Count.perElement())
                .apply("FailureCounts", View.asMap());
    }

    /** As {@link #commit(State, String, VersionedObjectStore, Map)}, for a run in which no record was routed to a failure sink. */
    public static ActionResult commit(final State state, final String jobName, final VersionedObjectStore store) throws IOException {
        return commit(state, jobName, store, Map.of());
    }

    /**
     * Commits the positions of the state to its store. Returns what happened; throws IllegalStateException
     * when the positions were not committed and trying again would not change that, IOException when the
     * store could not be reached.
     *
     * @param failures the number of records routed to the failure sinks by the steps the commit covers, by step
     */
    public static ActionResult commit(
            final State state,
            final String jobName,
            final VersionedObjectStore store,
            final Map<String, Long> failures) throws IOException {

        if(!state.commits()) {
            LOG.info("{}: commit is false, {} is left as it is", State.NAME, state.getStore());
            return ActionResult.of(OPERATION, state.getStore(), "SKIPPED",
                    payload(state, state.getGeneration(), "commit is false", Map.of()));
        }
        if(!state.moved()) {
            LOG.info("{}: no cursor moved, {} is left as it is", State.NAME, state.getStore());
            return ActionResult.of(OPERATION, state.getStore(), "SKIPPED",
                    payload(state, state.getGeneration(), "no cursor moved", Map.of()));
        }

        final Map<String, Long> routed = new TreeMap<>();
        failures.forEach((step, count) -> {
            if(count != null && count > 0) {
                routed.put(step, count);
            }
        });
        if(!routed.isEmpty()) {
            final long total = routed.values().stream().mapToLong(Long::longValue).sum();
            final String steps = String.join(", ", routed.entrySet().stream().map(e -> e.getKey() + ": " + e.getValue()).toList());
            if(!state.commitsOverFailures()) {
                throw new IllegalStateException(State.NAME + ": the positions were not committed. " + total
                        + (total == 1 ? " record was" : " records were") + " routed to the failure sinks by the steps the"
                        + " commit covers (" + steps + "): they did not reach their destination, and the next run would"
                        + " not read them again. " + state.getStore() + " is left as it is, so the next run takes this"
                        + " range again. Fix what fails, or set system.state.onFailures: commit when those records are"
                        + " replayed from the failure sinks");
            }
            LOG.warn("{}: {} routed to the failure sinks by the steps the commit covers ({}), and the positions are"
                            + " committed all the same (onFailures: commit): the next run does not read them again",
                    State.NAME, total == 1 ? "1 record was" : total + " records were", steps);
        }

        final byte[] document = state.document(jobName, Instant.now());
        if(document.length > State.MAX_DOCUMENT_BYTES) {
            // the load leaves room for the job name: this is one longer than that room
            throw new IllegalStateException(State.NAME + ": the positions were not committed. " + state.getStore()
                    + " would hold " + document.length + " bytes, and a state object holds at most "
                    + State.MAX_DOCUMENT_BYTES + ": the next run could not read it");
        }
        try {
            final long generation = store.write(state.getStore(), document, "application/json", state.getGeneration());
            LOG.info("{}: committed {} to {} (generation {} -> {})",
                    State.NAME, describe(state), state.getStore(), state.getGeneration(), generation);
            return ActionResult.of(OPERATION, state.getStore(), "DONE", payload(state, generation, null, routed));
        } catch (final VersionedObjectStore.PreconditionFailedException e) {
            final VersionedObjectStore.Snapshot current = store.read(state.getStore(), State.MAX_DOCUMENT_BYTES);
            final String expected = state.getGeneration() == VersionedObjectStore.NOT_EXISTS
                    ? "did not exist" : "was at generation " + state.getGeneration();
            final String prefix = State.NAME + ": the positions were not committed. " + state.getStore() + " "
                    + expected + " when this run read it";
            if(!current.exists()) {
                throw new IllegalStateException(prefix + " and does not exist now: it was deleted while this run was"
                        + " running. " + consequence());
            }
            State.Document written = null;
            if(current.bytes() != null) {
                try {
                    written = State.parseDocument(current.text());
                } catch (final IllegalArgumentException notAStateObject) {
                    // reported below
                }
            }
            if(written == null) {
                throw new IllegalStateException(prefix + " and is now at generation " + current.generation()
                        + ", holding something that is not a state object. " + consequence());
            }
            if(state.getRunId().equals(written.runId())) {
                // what a second execution of this step finds after the first one went through
                LOG.info("{}: {} already holds the commit of this run (generation {}): nothing written",
                        State.NAME, state.getStore(), current.generation());
                return ActionResult.of(OPERATION, state.getStore(), "DONE",
                        payload(state, current.generation(), "already committed", routed));
            }
            throw new IllegalStateException(prefix + " and is now at generation " + current.generation()
                    + ": another run committed while this one was running"
                    + (written.jobName() == null ? "" : " (job " + written.jobName() + ")")
                    + (written.committedAt() == null ? "" : ", at " + written.committedAt())
                    + ". " + consequence());
        }
    }

    private static String consequence() {
        return "What this run wrote stays written, and the next run starts from the positions stored now";
    }

    private static String describe(final State state) {
        final StringBuilder sb = new StringBuilder();
        for(final Map.Entry<String, State.Range> entry : state.getCursors().entrySet()) {
            if(!sb.isEmpty()) {
                sb.append(", ");
            }
            sb.append(entry.getKey()).append(": ").append(entry.getValue().from()).append(" -> ").append(entry.getValue().until());
        }
        return sb.toString();
    }

    private static String payload(
            final State state,
            final long generation,
            final String note,
            final Map<String, Long> failures) {

        final JsonObject json = new JsonObject();
        json.addProperty("store", state.getStore());
        json.addProperty("generation", generation);
        json.addProperty("runId", state.getRunId());
        final JsonObject cursors = new JsonObject();
        for(final Map.Entry<String, State.Range> entry : state.getCursors().entrySet()) {
            final JsonObject range = new JsonObject();
            range.addProperty("from", entry.getValue().from());
            range.addProperty("until", entry.getValue().until());
            cursors.add(entry.getKey(), range);
        }
        json.add("cursors", cursors);
        if(!failures.isEmpty()) {
            final JsonObject counts = new JsonObject();
            failures.forEach(counts::addProperty);
            json.add("failures", counts);
        }
        if(note != null) {
            json.addProperty("note", note);
        }
        return json.toString();
    }

    private static class SeedDoFn extends DoFn<String, MElement> {

        @ProcessElement
        public void processElement(final ProcessContext c) {
            c.output(MElement.createDummyElement(c.timestamp()));
        }

    }

    /** A failure record as the name of the step that routed it: what is counted. */
    private static class StepNameDoFn extends DoFn<BadRecord, String> {

        private final String step;

        StepNameDoFn(final String step) {
            this.step = step;
        }

        @ProcessElement
        public void processElement(final ProcessContext c) {
            c.output(step);
        }

    }

    private static class CommitDoFn extends DoFn<MElement, MElement> {

        private final State state;
        private final String jobName;
        private final PCollectionView<Map<String, Long>> failureCounts;

        CommitDoFn(final State state, final String jobName, final PCollectionView<Map<String, Long>> failureCounts) {
            this.state = state;
            this.jobName = jobName;
            this.failureCounts = failureCounts;
        }

        @ProcessElement
        public void processElement(final ProcessContext c) throws Exception {
            final Instant startedAt = Instant.now();
            final Map<String, Long> failures = failureCounts == null ? Map.of() : c.sideInput(failureCounts);
            final VersionedObjectStore store = VersionedObjectStore.of(state.getStore());
            for(int attempt = 1; ; attempt++) {
                try {
                    final ActionResult result = commit(state, jobName, store, failures);
                    c.output(Action.createEnvelope(SERVICE, result, startedAt, c.timestamp()));
                    return;
                } catch (final IOException e) {
                    // The store was not reached, or did not answer. A write whose answer was lost is found by
                    // the next attempt as "already committed".
                    if(attempt >= WRITE_ATTEMPTS) {
                        throw new IllegalStateException(State.NAME + ": the positions were not committed. Writing "
                                + state.getStore() + " failed " + attempt + " times: " + e.getMessage(), e);
                    }
                    LOG.warn("{}: attempt {}/{} to write {} failed: {}. retrying",
                            State.NAME, attempt, WRITE_ATTEMPTS, state.getStore(), e.getMessage());
                    Thread.sleep(BACKOFF_MILLIS * attempt);
                }
            }
        }

    }

}
