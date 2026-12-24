package com.mercari.solution.util.pipeline.screen;

import com.google.common.hash.Hashing;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.mercari.solution.module.Logging;
import com.mercari.solution.util.pipeline.feature.FeatureValues;
import com.mercari.solution.util.pipeline.glm.Baselines;
import com.mercari.solution.util.pipeline.glm.FitState;
import com.mercari.solution.util.pipeline.glm.GatherFn;
import com.mercari.solution.util.pipeline.glm.StatMath;
import com.mercari.solution.util.pipeline.glm.VectorAccumulator;
import com.mercari.solution.module.MElement;
import com.mercari.solution.module.Module;
import com.mercari.solution.util.ExpressionUtil;
import com.mercari.solution.util.domain.file.ResourceUtil;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.IterableCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.DefaultTrigger;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Beam wiring of the screen transform: prepare rows → units (a GroupByKey, or one row each) → score units into
 * bundle-local accumulators → Combine per (column, transform) key → gather → one finalize step emitting the
 * scoring records and the summary. With conditioning: a moments pass, {@code maxIter} unrolled Newton passes
 * (each one Combine, the controller a tiny ParDo with the previous state as side input), and one partial pass
 * whose sums join the finalize step as a side input. Every stage is a bounded Combine; the pass count does
 * not depend on the data.
 */
public final class ScreenStages {

    private static final Logger LOG = LoggerFactory.getLogger(ScreenStages.class);

    private ScreenStages() {}

    private static final String SEP = String.valueOf((char) 1);
    /** the key of the seed among the partial sums, dropped before the report (never a column or a sums key) */
    private static final int SEED_KEY = Integer.MIN_VALUE;

    public record Outputs(PCollection<MElement> records, PCollection<MElement> summary, PCollection<MElement> suggestions, PCollection<BadRecord> failures) {}

    /** Engine rejections that only the input can tell (called by the module before wiring). */
    public static List<String> engineConstraints(final PCollection<MElement> input, final ScreenSpec spec) {
        final List<String> errors = new ArrayList<>();
        final WindowingStrategy<?, ?> strategy = input.getWindowingStrategy();
        if (spec.hasConditioning() && !(strategy.getWindowFn() instanceof GlobalWindows)) {
            errors.add("conditioning needs the global window (the Newton passes combine over the whole input); remove the windowing strategy or the conditioning block");
        }
        if (spec.selectionUri != null && !(strategy.getWindowFn() instanceof GlobalWindows)) {
            errors.add("output.selection needs the global window (one pass list per run; a windowed run would overwrite it per window)");
        }
        if (spec.needsWindowQuantiles() && !strategy.getWindowFn().isNonMerging()) {
            errors.add("rank / absdev of independent rows read the window's quantile sketch as a side input, which merging (session) windows cannot provide; use a global / fixed / sliding / calendar window, a group, or transforms: [raw]");
        }
        if (!(strategy.getTrigger() instanceof DefaultTrigger)) {
            errors.add("screen needs the default trigger (a triggered input fires the Combines once per pane: several partial summaries, and the conditioning singleton views break); remove strategy.trigger");
        }
        return errors;
    }

    public static Outputs apply(final PCollection<MElement> input, final ScreenSpec spec, final List<Logging> loggings, final boolean failFast) {
        final TupleTag<KV<String, ScreenRow>> rowTag = new TupleTag<>() {};
        final TupleTag<KV<Integer, ScoreAccumulator>> bookTag = new TupleTag<>() {};
        final TupleTag<BadRecord> failureTag = new TupleTag<>() {};

        final PCollectionTuple prepared = input.apply("Prepare", ParDo
                .of(new PrepareDoFn(spec, loggings, failFast, rowTag, bookTag, failureTag))
                .withOutputTags(rowTag, TupleTagList.of(bookTag).and(failureTag)));
        final PCollection<KV<String, ScreenRow>> rows = prepared.get(rowTag)
                .setCoder(KvCoder.of(StringUtf8Coder.of(), ScreenRow.CODER));
        final PCollection<KV<Integer, ScoreAccumulator>> bookkeeping = prepared.get(bookTag)
                .setCoder(KvCoder.of(VarIntCoder.of(), ScoreAccumulator.CODER));

        final Coder<KV<String, Iterable<ScreenRow>>> unitCoder = KvCoder.of(StringUtf8Coder.of(), IterableCoder.of(ScreenRow.CODER));
        final PCollection<KV<String, Iterable<ScreenRow>>> units;
        if (spec.isGrouped()) {
            units = rows.apply("Group", GroupByKey.create());
        } else {
            units = rows.apply("Units", ParDo.of(new SingletonUnitDoFn())).setCoder(unitCoder);
        }

        // independent rows with rank / absdev, value bins, a pair's 2-D grid: one pre-pass sketches the columns they
        // read over the window (per window under a windowing strategy; the singleton view carries the Combine's
        // default on an empty window). The joint's ratio suggestions read the candidates' minima in the finalize
        // step alone, so the scoring passes get the view only when their transforms / bins need it — or when a row
        // family's joint sums fill a missing joint value with the window mean; merging (session) windows cannot
        // carry the view, and the ratio is then not suggested (the difference still is) and a row missing a joint
        // value is left out of the joint sums (counted as nJointDropped)
        PCollectionView<WindowQuantiles> quantilesView = null;
        final List<PCollectionView<?>> scoreSideInputs = new ArrayList<>();
        final boolean nonMerging = input.getWindowingStrategy().getWindowFn().isNonMerging();
        final boolean jointMinima = spec.needsJointMinima() && nonMerging;
        final boolean jointFill = spec.needsJointFill() && nonMerging;
        if (spec.needsWindowQuantiles() || jointMinima || jointFill) {
            quantilesView = rows
                    .apply("WindowQuantiles", ParDo.of(new QuantilesDoFn(spec)))
                    .setCoder(WindowQuantiles.CODER)
                    .apply("WindowQuantiles_Combine", Combine.globally(new WindowQuantiles.Fn()).asSingletonView());
        }
        final PCollectionView<WindowQuantiles> scoreQuantilesView = spec.needsWindowQuantiles() || jointFill ? quantilesView : null;
        if (scoreQuantilesView != null) scoreSideInputs.add(scoreQuantilesView);

        final PCollection<KV<Integer, ScoreAccumulator>> scored = units
                .apply("ScoreUnits", ParDo.of(new ScoreUnitsDoFn(spec, scoreQuantilesView)).withSideInputs(scoreSideInputs))
                .setCoder(KvCoder.of(VarIntCoder.of(), ScoreAccumulator.CODER));
        final PCollection<KV<Integer, ScoreAccumulator>> combined = PCollectionList
                .of(scored)
                .and(bookkeeping)
                .apply("FlattenPartials", Flatten.pCollections())
                .apply("Combine", Combine.perKey(new ScoreAccumulator.Fn()))
                .setCoder(KvCoder.of(VarIntCoder.of(), ScoreAccumulator.CODER));

        // conditioning: moments → unrolled Newton passes → partial pass (all global-window Combines)
        PCollectionView<FitState> fitView = null;
        PCollectionView<Map<Integer, PartialAccumulator>> partialView = null;
        final List<PCollectionView<?>> finalizeSideInputs = new ArrayList<>();
        if (spec.hasConditioning()) {
            final ConditioningScorer scorer = new ConditioningScorer(spec);
            // singleton views over global Combines that always yield exactly one element (an empty vector when nothing
            // was evaluated), so the state chain never has an unready or empty view; the partial sums have a seed, which
            // adds nothing, for the same reason (a step waiting for a view that turns out empty may never run on the
            // DirectRunner: VectorAccumulator.SumPass, engine doc §6)
            final PCollectionView<VectorAccumulator> momentsView = rows
                    .apply("ConditioningMoments", ParDo.of(new MomentsDoFn(spec)))
                    .setCoder(VectorAccumulator.CODER)
                    .apply("ConditioningMoments_Combine", Combine.globally(new VectorAccumulator.Fn()))
                    .apply("ConditioningMoments_View", View.asSingleton());
            PCollectionView<FitState> state = input.getPipeline()
                    .apply("ConditioningInit", Create.of(scorer.k))
                    .apply("ConditioningInit_State", ParDo.of(new InitDoFn(spec, momentsView)).withSideInputs(momentsView))
                    .setCoder(SerializableCoder.of(FitState.class))
                    .apply("ConditioningInit_View", View.asSingleton());
            // the fit passes read a projection of the units (label, baseline, weight, F): maxIter passes over the
            // conditioning columns only, not over every candidate column
            final PCollection<KV<String, Iterable<ScreenRow>>> fitUnits = units
                    .apply("ConditioningProject", ParDo.of(new ProjectDoFn(spec)))
                    .setCoder(unitCoder);
            for (int it = 1; it <= spec.conditioningMaxIter; it++) {
                final PCollection<VectorAccumulator> evaluation = fitUnits
                        .apply("ConditioningFit" + it, ParDo.of(new FitPassDoFn(spec, momentsView, state)).withSideInputs(momentsView, state))
                        .setCoder(VectorAccumulator.CODER)
                        .apply("ConditioningFit" + it + "_Combine", new VectorAccumulator.SumPass());
                state = evaluation
                        .apply("ConditioningFit" + it + "_Advance", ParDo.of(new AdvanceDoFn(spec, state)).withSideInputs(state))
                        .setCoder(SerializableCoder.of(FitState.class))
                        .apply("ConditioningFit" + it + "_View", View.asSingleton());
            }
            fitView = state;
            // the partial pass reads the sketches for its transforms / bins / grids only: the joint's window means are the
            // score pass's alone
            final PCollectionView<WindowQuantiles> partialQuantilesView = spec.needsWindowQuantiles() ? quantilesView : null;
            final List<PCollectionView<?>> partialSideInputs = new ArrayList<>(List.of(momentsView, fitView));
            if (partialQuantilesView != null) partialSideInputs.add(partialQuantilesView);
            final Coder<KV<Integer, PartialAccumulator>> partialCoder = KvCoder.of(VarIntCoder.of(), PartialAccumulator.CODER);
            final PCollection<KV<Integer, PartialAccumulator>> partials = units
                    .apply("ConditioningPartial", ParDo.of(new PartialPassDoFn(spec, momentsView, fitView, partialQuantilesView)).withSideInputs(partialSideInputs))
                    .setCoder(partialCoder);
            partialView = PCollectionList.of(partials)
                    .and(input.getPipeline().apply("ConditioningPartial_Seed", Create.of(KV.of(SEED_KEY, new PartialAccumulator())).withCoder(partialCoder)))
                    .apply("ConditioningPartial_Flatten", Flatten.pCollections())
                    .apply("ConditioningPartial_Combine", Combine.perKey(new PartialAccumulator.Fn()))
                    .apply("ConditioningPartial_View", View.asMap());
            finalizeSideInputs.add(fitView);
            finalizeSideInputs.add(partialView);
        }

        final TupleTag<MElement> recordTag = new TupleTag<>() {};
        final TupleTag<MElement> summaryTag = new TupleTag<>() {};
        final TupleTag<MElement> suggestionTag = new TupleTag<>() {};
        // the finalize step reads the window sketches for the suggestions' bin representatives, the pair grids'
        // edges (the interaction shapes), the joint's candidate minima (the ratio suggestions) and the categorical level
        // dictionaries; nothing else there does
        final boolean finalizeReadsSketches = (spec.suggestionsOn || spec.hasPairShape() || spec.needsJointMinima() || spec.hasCategoricals()) && quantilesView != null;
        if (finalizeReadsSketches) finalizeSideInputs.add(quantilesView);
        // in the global window the Combine emits its (empty) default on empty input, so the summary is always produced
        final Combine.Globally<KV<Integer, ScoreAccumulator>, List<KV<Integer, ScoreAccumulator>>> gather =
                Combine.globally(new GatherFn<KV<Integer, ScoreAccumulator>>(KvCoder.of(VarIntCoder.of(), ScoreAccumulator.CODER)));
        final PCollectionTuple finalized = combined
                .apply("Gather", combined.getWindowingStrategy().getWindowFn() instanceof GlobalWindows ? gather : gather.withoutDefaults())
                .apply("Finalize", ParDo.of(new FinalizeDoFn(spec, recordTag, summaryTag, suggestionTag, fitView, partialView, finalizeReadsSketches ? quantilesView : null))
                        .withSideInputs(finalizeSideInputs)
                        .withOutputTags(recordTag, TupleTagList.of(summaryTag).and(suggestionTag)));
        return new Outputs(finalized.get(recordTag), finalized.get(summaryTag), finalized.get(suggestionTag), prepared.get(failureTag));
    }

    /** Reads one element into a {@link ScreenRow}, applying the time window and the validity rules. */
    static class PrepareDoFn extends DoFn<MElement, KV<String, ScreenRow>> {
        private final ScreenSpec spec;
        private final Map<String, Logging> logs;
        private final boolean failFast;
        private final TupleTag<KV<String, ScreenRow>> rowTag;
        private final TupleTag<KV<Integer, ScoreAccumulator>> bookTag;
        private final TupleTag<BadRecord> failureTag;
        private final List<String> columns;
        private transient ExpressionUtil.Expression labelExpression;
        private transient Map<String, Double> expressionValues;
        /** bundle-local run counts per window: one bookkeeping element per bundle instead of one per row */
        private transient Map<BoundedWindow, ScoreAccumulator> books;

        PrepareDoFn(final ScreenSpec spec, final List<Logging> loggings, final boolean failFast,
                    final TupleTag<KV<String, ScreenRow>> rowTag, final TupleTag<KV<Integer, ScoreAccumulator>> bookTag, final TupleTag<BadRecord> failureTag) {
            this.spec = spec;
            this.logs = Logging.map(loggings);
            this.failFast = failFast;
            this.rowTag = rowTag;
            this.bookTag = bookTag;
            this.failureTag = failureTag;
            this.columns = spec.rowColumns();
        }

        @Setup
        public void setup() {
            if (spec.labelExpr != null) {
                labelExpression = ExpressionUtil.createDefaultExpression(spec.labelExpr);
                expressionValues = new HashMap<>();
            }
        }

        @StartBundle
        public void startBundle() {
            books = new HashMap<>();
        }

        @FinishBundle
        public void finishBundle(final FinishBundleContext c) {
            for (final Map.Entry<BoundedWindow, ScoreAccumulator> e : books.entrySet()) {
                c.output(bookTag, KV.of(ScoreAccumulator.BOOKKEEPING_KEY, e.getValue()), e.getKey().maxTimestamp(), e.getKey());
            }
        }

        @ProcessElement
        public void processElement(final ProcessContext c, final BoundedWindow window) {
            final MElement input = c.element();
            if (input == null) return;
            try {
                Logging.log(LOG, logs, "input", input);
                final Map<String, Object> values = input.asPrimitiveMap();
                final double[] book = new double[ScoreAccumulator.SLOTS];
                book[ScoreAccumulator.ROWS_IN] = 1;

                final long time;
                if (spec.timeField != null) {
                    final Long millis = FeatureValues.toEpochMillis(values.get(spec.timeField), spec.timeFieldType);
                    if (millis == null) throw new IllegalArgumentException("time.field '" + spec.timeField + "' is null or not a timestamp");
                    time = millis;
                } else {
                    // bounded sources without a timestampAttribute carry TIMESTAMP_MIN_VALUE: keep it out of the summary range
                    final long ts = c.timestamp().getMillis();
                    time = ts <= BoundedWindow.TIMESTAMP_MIN_VALUE.getMillis() ? ScreenRow.NO_TIME : ts;
                }
                if ((spec.timeToMillis != null && time > spec.timeToMillis) || (spec.timeFromMillis != null && time < spec.timeFromMillis)) {
                    book[ScoreAccumulator.ROWS_TIME_FILTERED] = 1;
                    count(window, book);
                    return;
                }

                final Double label = label(values);
                final String group = spec.group == null ? null : text(values.get(spec.group));
                final Double weight = spec.weightField == null ? 1d : FeatureValues.toDouble(values.get(spec.weightField));
                final boolean invalid = label == null || !Double.isFinite(label)
                        || (spec.group != null && group == null)
                        || (spec.isPoisson() && label < 0)
                        || weight == null || !Double.isFinite(weight) || weight < 0;
                if (invalid) {
                    book[ScoreAccumulator.ROWS_INVALID] = 1;
                    count(window, book);
                    Logging.log(LOG, logs, "invalid", input);
                    return;
                }
                final Double baseline = spec.hasBaseline() ? FeatureValues.toDouble(values.get(spec.baselineField)) : null;
                final double[] x = new double[columns.size()];
                for (int i = 0; i < x.length; i++) {
                    final Double v = FeatureValues.toDouble(values.get(columns.get(i)));
                    x[i] = v == null ? Double.NaN : v;
                }
                String period = null;
                if (spec.periodsBucket != null) {
                    final Long periodMillis = spec.periodsField.equals(spec.timeField)
                            ? time
                            : FeatureValues.toEpochMillis(values.get(spec.periodsField), spec.periodsFieldType);
                    if (periodMillis != null) period = StatMath.periodBucket(periodMillis, spec.periodsBucket);
                }
                final String identity = identity(values);
                // the heterogeneity modifier's level: the declared field's value as text, the group key's rendering
                // (bytes as base64, integral doubles without ".0"); a null value is its own level
                String level = null;
                if (spec.heterogeneityField != null) {
                    final String v = text(values.get(spec.heterogeneityField));
                    level = v == null ? ScreenSpec.LEVEL_NULL : v;
                }
                // the categorical candidates' values as text (a null value is its own level)
                String[] cat = null;
                if (spec.hasCategoricals()) {
                    cat = new String[spec.categoricals.size()];
                    for (int i = 0; i < cat.length; i++) {
                        final Object v = values.get(spec.categoricals.get(i));
                        cat[i] = v == null ? ScreenSpec.LEVEL_NULL : String.valueOf(v);
                    }
                }
                final ScreenRow row = new ScreenRow(group, identity, time, period, level, label, baseline == null ? Double.NaN : baseline, weight, x, cat);
                c.output(rowTag, KV.of(group == null ? identity : group, row));
                count(window, book);
            } catch (final Throwable e) {
                c.output(failureTag, Module.processError("Failed to prepare screen input", input, e, failFast));
            }
        }

        /** Adds a row's run counts to the bundle's bookkeeping of its window (a row that failed is not counted). */
        private void count(final BoundedWindow window, final double[] book) {
            books.computeIfAbsent(window, w -> new ScoreAccumulator()).add(null, book);
        }

        private Double label(final Map<String, Object> values) {
            if (labelExpression == null) return FeatureValues.toDouble(values.get(spec.labelField));
            expressionValues.clear();
            for (final String v : labelExpression.getVariableNames()) {
                final Double d = FeatureValues.toDouble(values.get(v));
                expressionValues.put(v, d == null ? Double.NaN : d);
            }
            return labelExpression.evaluate(expressionValues);
        }

        /**
         * Deterministic row identity: a 128-bit hash of the declared rowId fields, else of every field value in
         * name order (the sort tie-break, the noise seed and, for independent rows, the unit key — a short token
         * instead of the whole record through the shuffle).
         */
        private String identity(final Map<String, Object> values) {
            final StringBuilder sb = new StringBuilder();
            if (!spec.rowId.isEmpty()) {
                for (final String f : spec.rowId) sb.append(text(values.get(f))).append(SEP);
            } else {
                for (final Map.Entry<String, Object> e : new TreeMap<>(values).entrySet()) {
                    sb.append(e.getKey()).append('=').append(text(e.getValue())).append(SEP);
                }
            }
            return Hashing.murmur3_128().hashString(sb, StandardCharsets.UTF_8).toString();
        }

        private static String text(final Object value) {
            if (value == null) return null;
            if (value instanceof Double d && d == Math.rint(d) && !Double.isInfinite(d)) return String.valueOf(d.longValue());
            if (value instanceof Float f && f == Math.rint(f) && !Float.isInfinite(f)) return String.valueOf(f.longValue());
            if (value instanceof byte[] b) return Base64.getEncoder().encodeToString(b);
            if (value instanceof ByteBuffer bb) {
                final ByteBuffer d = bb.duplicate();
                final byte[] b = new byte[d.remaining()];
                d.get(b);
                return Base64.getEncoder().encodeToString(b);
            }
            return String.valueOf(value);
        }
    }

    /**
     * The window quantile pre-pass (independent rows with rank / absdev, value bins, a pair's 2-D grid): the
     * sketched columns ({@link ScreenSpec#sketchedColumns}) of the rows that will be scored — a row whose baseline
     * is invalid for its form is skipped whole or dropped ({@code baseline.invalid}), so it enters no sketch — into
     * per-bundle sketches, one output per bundle and window (combined globally).
     */
    static class QuantilesDoFn extends DoFn<KV<String, ScreenRow>, WindowQuantiles> {
        private final ScreenSpec spec;
        private transient int[] sketched;
        private transient Map<BoundedWindow, WindowQuantiles> partials;

        QuantilesDoFn(final ScreenSpec spec) {
            this.spec = spec;
        }

        @Setup
        public void setup() {
            sketched = spec.sketchedColumns();
        }

        @StartBundle
        public void startBundle() {
            partials = new HashMap<>();
        }

        @ProcessElement
        public void processElement(final ProcessContext c, final BoundedWindow window) {
            final ScreenRow row = c.element().getValue();
            if (spec.hasBaseline() && !Baselines.validRow(spec.baselineForm, row.baseline)) return;
            // the candidates and the shuffle reference when their sketches are read (rank / absdev of independent rows,
            // the value bins) and, for a pair's 2-D grid, its members' conditioning columns — a sketch index is the x column;
            // the same pass counts the categorical candidates' levels
            final WindowQuantiles q = partials.computeIfAbsent(window, w -> new WindowQuantiles(spec.sketchColumns(), spec.categoricals.size()));
            q.update(row.x, sketched);
            q.updateLevels(row.cat);
        }

        @FinishBundle
        public void finishBundle(final FinishBundleContext c) {
            for (final Map.Entry<BoundedWindow, WindowQuantiles> w : partials.entrySet()) {
                c.output(w.getValue(), w.getKey().maxTimestamp(), w.getKey());
            }
            partials = new HashMap<>();
        }
    }

    /** Independent rows: every row is its own unit. */
    static class SingletonUnitDoFn extends DoFn<KV<String, ScreenRow>, KV<String, Iterable<ScreenRow>>> {
        @ProcessElement
        public void processElement(final ProcessContext c) {
            c.output(KV.of(c.element().getKey(), List.of(c.element().getValue())));
        }
    }

    /**
     * Scores units into bundle-local accumulator maps (one per window), flushed once per bundle: a partial
     * combine, so the shuffle carries keys x bundles elements instead of units x columns.
     */
    static class ScoreUnitsDoFn extends DoFn<KV<String, Iterable<ScreenRow>>, KV<Integer, ScoreAccumulator>> {
        private final ScreenSpec spec;
        /** the window quantile sketches (null without the pre-pass, see {@link ScreenSpec#needsWindowQuantiles}) */
        private final PCollectionView<WindowQuantiles> quantilesView;
        private transient GroupScorer scorer;
        private transient Map<BoundedWindow, Map<Integer, ScoreAccumulator>> partials;

        ScoreUnitsDoFn(final ScreenSpec spec, final PCollectionView<WindowQuantiles> quantilesView) {
            this.spec = spec;
            this.quantilesView = quantilesView;
        }

        @Setup
        public void setup() {
            scorer = new GroupScorer(spec);
        }

        @StartBundle
        public void startBundle() {
            partials = new HashMap<>();
        }

        @ProcessElement
        public void processElement(final ProcessContext c, final BoundedWindow window) {
            final List<ScreenRow> rows = new ArrayList<>();
            for (final ScreenRow r : c.element().getValue()) rows.add(r);
            if (rows.isEmpty()) return;
            if (quantilesView != null) scorer.withWindowQuantiles(c.sideInput(quantilesView));
            scorer.score(rows, c.element().getKey(), partials.computeIfAbsent(window, w -> new HashMap<>()));
        }

        @FinishBundle
        public void finishBundle(final FinishBundleContext c) {
            for (final Map.Entry<BoundedWindow, Map<Integer, ScoreAccumulator>> w : partials.entrySet()) {
                for (final Map.Entry<Integer, ScoreAccumulator> e : w.getValue().entrySet()) {
                    c.output(KV.of(e.getKey(), e.getValue()), w.getKey().maxTimestamp(), w.getKey());
                }
            }
            partials = new HashMap<>();
        }
    }

    /** Standardisation sums of the conditioning columns, one vector per row (combined globally). */
    static class MomentsDoFn extends DoFn<KV<String, ScreenRow>, VectorAccumulator> {
        private final ScreenSpec spec;
        private transient ConditioningScorer scorer;
        private transient VectorAccumulator partial;

        MomentsDoFn(final ScreenSpec spec) {
            this.spec = spec;
        }

        @Setup
        public void setup() {
            scorer = new ConditioningScorer(spec);
        }

        @StartBundle
        public void startBundle() {
            partial = new VectorAccumulator();
        }

        @ProcessElement
        public void processElement(final ProcessContext c) {
            partial.add(scorer.moments(c.element().getValue()));
        }

        @FinishBundle
        public void finishBundle(final FinishBundleContext c) {
            if (!partial.isEmpty()) c.output(partial, GlobalWindow.INSTANCE.maxTimestamp(), GlobalWindow.INSTANCE);
            partial = new VectorAccumulator();
        }
    }

    /** The state before the first pass: θ = 0 with the intercept at the prior mean (from the moments). */
    static class InitDoFn extends DoFn<Integer, FitState> {
        private final ScreenSpec spec;
        private final PCollectionView<VectorAccumulator> momentsView;

        InitDoFn(final ScreenSpec spec, final PCollectionView<VectorAccumulator> momentsView) {
            this.spec = spec;
            this.momentsView = momentsView;
        }

        @ProcessElement
        public void processElement(final ProcessContext c) {
            final ConditioningScorer scorer = new ConditioningScorer(spec);
            c.output(FitState.initial(c.element(), scorer.initialTheta(c.sideInput(momentsView).getValues())));
        }
    }

    /** Projects a unit to what the Newton passes read: label, baseline, weight and the conditioning columns. */
    static class ProjectDoFn extends DoFn<KV<String, Iterable<ScreenRow>>, KV<String, Iterable<ScreenRow>>> {
        private final ScreenSpec spec;

        ProjectDoFn(final ScreenSpec spec) {
            this.spec = spec;
        }

        @ProcessElement
        public void processElement(final ProcessContext c) {
            final List<ScreenRow> projected = new ArrayList<>();
            for (final ScreenRow r : c.element().getValue()) {
                projected.add(r.conditioningOnly(spec));
            }
            c.output(KV.of(c.element().getKey(), projected));
        }
    }

    /** One Newton pass over the projected units: evaluates every scored unit at the state's proposal (nothing once converged). */
    static class FitPassDoFn extends DoFn<KV<String, Iterable<ScreenRow>>, VectorAccumulator> {
        private final ScreenSpec spec;
        private final PCollectionView<VectorAccumulator> momentsView;
        private final PCollectionView<FitState> stateView;
        private transient GroupScorer groups;
        private transient ConditioningScorer scorer;
        private transient VectorAccumulator partial;

        FitPassDoFn(final ScreenSpec spec, final PCollectionView<VectorAccumulator> momentsView, final PCollectionView<FitState> stateView) {
            this.spec = spec;
            this.momentsView = momentsView;
            this.stateView = stateView;
        }

        @Setup
        public void setup() {
            groups = new GroupScorer(spec);
            scorer = new ConditioningScorer(spec, 0);   // projected rows: F starts at 0
        }

        @StartBundle
        public void startBundle() {
            partial = new VectorAccumulator();
        }

        @ProcessElement
        public void processElement(final ProcessContext c) {
            final FitState state = c.sideInput(stateView);
            final VectorAccumulator moments = c.sideInput(momentsView);
            if (state.converged || moments.isEmpty()) return;
            final List<ScreenRow> rows = new ArrayList<>();
            for (final ScreenRow r : c.element().getValue()) rows.add(r);
            if (rows.isEmpty()) return;
            final GroupScorer.Unit unit = groups.prepare(rows, c.element().getKey());
            if (unit.skip != Baselines.Skip.NONE) return;
            partial.add(scorer.evaluate(unit, state.proposal, moments.getValues()));
        }

        @FinishBundle
        public void finishBundle(final FinishBundleContext c) {
            if (!partial.isEmpty()) c.output(partial, GlobalWindow.INSTANCE.maxTimestamp(), GlobalWindow.INSTANCE);
            partial = new VectorAccumulator();
        }
    }

    /** The Newton controller: previous state + the pass evaluation → next state. */
    static class AdvanceDoFn extends DoFn<VectorAccumulator, FitState> {
        private final ScreenSpec spec;
        private final PCollectionView<FitState> stateView;

        AdvanceDoFn(final ScreenSpec spec, final PCollectionView<FitState> stateView) {
            this.spec = spec;
            this.stateView = stateView;
        }

        @ProcessElement
        public void processElement(final ProcessContext c) {
            final FitState previous = c.sideInput(stateView);
            // side-input values must not be mutated: the controller advances a copy
            final FitState next = SerializableUtils.clone(previous).advance(c.element().getValues(), spec.conditioningL2, spec.conditioningTol);
            LOG.info("screen conditioning iteration {}: objective {} converged={} rejected={}", next.iteration,
                    next.objectiveHistory.isEmpty() ? null : next.objectiveHistory.get(next.objectiveHistory.size() - 1), next.converged, next.rejected);
            c.output(next);
        }
    }

    /** The partial-test sums per (column, transform) at the fitted model (per period too), bundle-local like the score pass. */
    static class PartialPassDoFn extends DoFn<KV<String, Iterable<ScreenRow>>, KV<Integer, PartialAccumulator>> {
        private final ScreenSpec spec;
        private final PCollectionView<VectorAccumulator> momentsView;
        private final PCollectionView<FitState> stateView;
        /** the window quantile sketches (null without the pre-pass, see {@link ScreenSpec#needsWindowQuantiles}) */
        private final PCollectionView<WindowQuantiles> quantilesView;
        private transient GroupScorer groups;
        private transient ConditioningScorer scorer;
        private transient Map<Integer, PartialAccumulator> partial;

        PartialPassDoFn(final ScreenSpec spec, final PCollectionView<VectorAccumulator> momentsView, final PCollectionView<FitState> stateView,
                        final PCollectionView<WindowQuantiles> quantilesView) {
            this.spec = spec;
            this.momentsView = momentsView;
            this.stateView = stateView;
            this.quantilesView = quantilesView;
        }

        @Setup
        public void setup() {
            groups = new GroupScorer(spec);
            scorer = new ConditioningScorer(spec);
        }

        @StartBundle
        public void startBundle() {
            partial = new HashMap<>();
        }

        @ProcessElement
        public void processElement(final ProcessContext c) {
            final FitState state = c.sideInput(stateView);
            final VectorAccumulator moments = c.sideInput(momentsView);
            if (!state.hasBest || moments.isEmpty()) return;
            final List<ScreenRow> rows = new ArrayList<>();
            for (final ScreenRow r : c.element().getValue()) rows.add(r);
            if (rows.isEmpty()) return;
            final GroupScorer.Unit unit = groups.prepare(rows, c.element().getKey());
            if (unit.skip != Baselines.Skip.NONE) return;
            if (quantilesView != null) scorer.withWindowQuantiles(c.sideInput(quantilesView));
            scorer.partial(unit, groups.columns(unit), state.bestTheta, moments.getValues(), partial);
        }

        @FinishBundle
        public void finishBundle(final FinishBundleContext c) {
            for (final Map.Entry<Integer, PartialAccumulator> e : partial.entrySet()) {
                c.output(KV.of(e.getKey(), e.getValue()), GlobalWindow.INSTANCE.maxTimestamp(), GlobalWindow.INSTANCE);
            }
            partial = new HashMap<>();
        }
    }

    static class FinalizeDoFn extends DoFn<List<KV<Integer, ScoreAccumulator>>, MElement> {
        private static final Gson SELECTION_GSON = new GsonBuilder().setPrettyPrinting().serializeNulls().create();
        private final ScreenSpec spec;
        private final TupleTag<MElement> recordTag;
        private final TupleTag<MElement> summaryTag;
        private final TupleTag<MElement> suggestionTag;
        private final PCollectionView<FitState> fitView;
        private final PCollectionView<Map<Integer, PartialAccumulator>> partialView;
        /** the window sketches (the suggestions' bin representatives and edges; null without the pre-pass) */
        private final PCollectionView<WindowQuantiles> quantilesView;

        FinalizeDoFn(final ScreenSpec spec, final TupleTag<MElement> recordTag, final TupleTag<MElement> summaryTag,
                     final TupleTag<MElement> suggestionTag, final PCollectionView<FitState> fitView,
                     final PCollectionView<Map<Integer, PartialAccumulator>> partialView, final PCollectionView<WindowQuantiles> quantilesView) {
            this.spec = spec;
            this.recordTag = recordTag;
            this.summaryTag = summaryTag;
            this.suggestionTag = suggestionTag;
            this.fitView = fitView;
            this.partialView = partialView;
            this.quantilesView = quantilesView;
        }

        @ProcessElement
        public void processElement(final ProcessContext c) {
            final Map<Integer, ScoreAccumulator> accumulators = new HashMap<>();
            for (final KV<Integer, ScoreAccumulator> kv : c.element()) {
                accumulators.merge(kv.getKey(), kv.getValue(), ScoreAccumulator::merge);
            }
            FitState fit = null;
            Map<Integer, PartialAccumulator> partials = null;
            if (fitView != null) {
                fit = c.sideInput(fitView);
                // Combine.perKey in the global window: exactly one accumulator per key
                partials = new HashMap<>(c.sideInput(partialView));
                partials.remove(SEED_KEY);
            }
            // the bins' geometry: the suggestions' representatives, the pass list's edges of a passing block, the pair
            // grids' edges and the joint's candidate minima
            ScreenReport.Bins bins = null;
            if (spec.hasBinned() || spec.hasPairShape() || spec.needsJointMinima() || spec.hasCategoricals()) {
                final GroupScorer scorer = new GroupScorer(spec).withWindowQuantiles(quantilesView == null ? null : c.sideInput(quantilesView));
                bins = new ScreenReport.Bins(scorer::binRepresentatives, scorer::binEdges, scorer::gridEdges, scorer::columnMin, scorer::categoricalLevels);
            }
            final ScreenReport.Result result = ScreenReport.build(spec, accumulators, partials, fit, bins);
            for (final Map<String, Object> record : result.records()) {
                c.output(recordTag, MElement.of(record, c.timestamp()));
            }
            c.output(summaryTag, MElement.of(result.summary(), c.timestamp()));
            for (final Map<String, Object> suggestion : result.suggestions()) {
                c.output(suggestionTag, MElement.of(suggestion, c.timestamp()));
            }
            if (spec.selectionUri != null) {
                // the pass list is a primary deliverable: a write failure fails the step (no silent partial run)
                ResourceUtil.writeString(spec.selectionUri, SELECTION_GSON.toJson(ScreenReport.selection(spec, result)));
                final int nColumns = ((List<?>) result.summary().get("passedColumns")).size();
                if (nColumns == 0) {
                    LOG.warn("screen selection written to {} with no column: a feature run reading it as output.include fails at assembly (output.include.empty)", spec.selectionUri);
                } else {
                    LOG.info("screen selection written to {}: {} columns", spec.selectionUri, nColumns);
                }
            }
            LOG.info("screen finalized: {} records, summary {}", result.records().size(), result.summary());
        }
    }
}
