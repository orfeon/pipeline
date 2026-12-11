package com.mercari.solution;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.mercari.solution.config.*;
import com.mercari.solution.module.*;
import com.mercari.solution.util.BuildInfo;
import com.mercari.solution.util.TemplateUtil;
import com.mercari.solution.util.pipeline.OptionUtil;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.options.*;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;
import java.util.stream.Collectors;

public class MPipeline {

    private static final Logger LOG = LoggerFactory.getLogger(MPipeline.class);

    public interface MPipelineOptions extends PipelineOptions {

        @Description("Config text body or config resource name.")
        @Validation.Required
        String getConfig();
        void setConfig(String config);

        @Description("Context for pipeline job.")
        String getContext();
        void setContext(String context);

        @Description("Config format. json or yaml.")
        @Default.Enum("unknown")
        Config.Format getFormat();
        void setFormat(Config.Format format);

        @Description("Request body content for the request source module (set per run in HTTP serve mode).")
        String getRequestBody();
        void setRequestBody(String requestBody);

        @Description("Force HTTP serve mode on/off. When unset, serve mode activates if the PORT environment variable is set (Cloud Run Service).")
        Boolean getServe();
        void setServe(Boolean serve);

        @Description("Load the config and assemble the pipeline (module validation, schema resolution, feature plan compilation) without running it.")
        @Default.Boolean(false)
        boolean getDryRun();
        void setDryRun(boolean dryRun);

        @Description("feature transform: in-memory sort buffer (MB) per key of the keyed stages before spilling to worker-local disk. Default: derived from the worker heap (16-256 MB). The transform parameter engine.spill.memoryMB takes precedence.")
        Integer getFeatureSpillMemoryMB();
        void setFeatureSpillMemoryMB(Integer featureSpillMemoryMB);

    }

    public interface MPipelineServerOptions extends MPipelineOptions {

        @Description("Working directory path for server.")
        String getWorkDir();
        void setWorkDir(String workDir);

    }

    public enum Runner {
        direct,
        dataflow,
        prism,
        portable,
        flink,
        spark
    }

    public static void main(final String[] args) throws IOException {

        // the build this launcher runs (the image's org.opencontainers.image.revision label carries the same commit)
        LOG.info("Build: {}", BuildInfo.describe());

        final MPipelineOptions pipelineOptions = PipelineOptionsFactory
                .fromArgs(OptionUtil.filterPipelineArgs(args))
                .as(MPipelineOptions.class);

        if(MPipelineHttpServer.isServeMode(pipelineOptions)) {
            MPipelineHttpServer.serve(pipelineOptions, args);
            return;
        }

        final Runner runner = OptionUtil.getRunner(pipelineOptions);
        LOG.info("Runner: {}", runner);

        final Config config = Config.load(
                pipelineOptions.getConfig(),
                pipelineOptions.getContext(),
                pipelineOptions.getFormat(),
                args);

        final String sameWorkWarning = ArgsEnv.sameWorkWarning(System.getenv(), config);
        if(sameWorkWarning != null) {
            LOG.warn(sameWorkWarning);
        }

        Options.setOptions(pipelineOptions, config.getOptions());

        final Pipeline pipeline = Pipeline.create(pipelineOptions);

        if(pipelineOptions.getDryRun()) {
            // assemble only: module validation, schema resolution and feature plan compilation run at
            // assembly time, so a failing config fails here without launching a job (same path as a real
            // run: system.failure.alterConfig fallback and the empty-pipeline short-circuit included; a
            // run that system.state would skip, onEmpty: skip, is assembled all the same)
            final Map<String, MCollection> outputs = apply(pipeline, pipelineOptions, args, config, false);
            final StringBuilder report = new StringBuilder("dry run: pipeline assembled successfully (not run)\n");
            for(final Map.Entry<String, MCollection> entry : outputs.entrySet()) {
                if(entry.getKey().endsWith(".failures")) {
                    continue;
                }
                report.append("  output ").append(entry.getKey()).append(": ").append(entry.getValue().getSchema()).append('\n');
            }
            if(config.getState() != null) {
                // read-only: the store was read when the config was loaded, and nothing is committed
                for(final String line : config.getState().describe(config)) {
                    report.append("  ").append(line).append('\n');
                }
            }
            // the deliverable of a dry run, printed once: the log goes to the same console, so logging it too
            // shows every line of the report twice (the feature transform prints its plan the same way)
            System.out.println(report);
            return;
        }

        final Map<String, MCollection> outputs = apply(pipeline, pipelineOptions, args, config, true);

        for(final Map.Entry<String, MCollection> entry : outputs.entrySet()) {
            if(entry.getKey().endsWith(".failures")) {
                continue;
            }
            LOG.info("output: {}, schema: {}", entry.getKey(), entry.getValue().getSchema());
        }

        final PipelineResult result = pipeline.run();
        if(runner == Runner.direct || runner == Runner.prism || runner == Runner.spark) {
            // These runners execute the job inside this process: a non-blocking submission (Prism's job
            // service; direct with blockOnRun=false) would be killed by the JVM exiting here, and a
            // Cloud Run Job would report success having processed nothing. Spark belongs here too: this
            // process is the driver, and SparkRunner.run() hands the pipeline to a background thread and
            // returns, so a failure would stay in a Future nobody reads — the driver would exit 0 and a
            // BigQuery procedure CALL or a Dataproc batch would report success for a pipeline that failed.
            // Dataflow must return right after submission (the FlexTemplate launcher's exit is not the
            // job's end), and flink / portable keep their own attached / detached semantics (an attached
            // run() blocks by itself; a detached submission is the caller's choice to not wait).
            final PipelineResult.State state = result.waitUntilFinish();
            LOG.info("Pipeline finished with state: {}", state);
            if(!PipelineResult.State.DONE.equals(state)) {
                throw new IllegalStateException("Pipeline finished with state: " + state);
            }
        }
    }

    /**
     * @param run true for a run, which {@code system.state} can skip ({@link #skipsRun}); false for a dry run,
     *            which assembles every module whatever the ranges are. The config assembled in place of one
     *            that failed ({@code system.failure.alterConfig}) is held to the same rule.
     */
    private static Map<String, MCollection> apply(
            final Pipeline pipeline,
            final MPipelineOptions pipelineOptions,
            final String[] args,
            final Config config,
            final boolean run) throws IOException {

        if(Optional.ofNullable(config.getEmpty()).orElse(false)) {
            // the trivial transform keeps the pipeline runnable; main() runs it (running it here too
            // used to submit the pipeline twice)
            LOG.info("Empty pipeline");
            pipeline.apply("Empty", Create.of("").withCoder(StringUtf8Coder.of()));
            return new HashMap<>();
        }

        if(run && skipsRun(pipeline, config)) {
            return new HashMap<>();
        }

        try {
            return apply(pipeline, config);
        } catch (final Throwable e) {
            LOG.error("Failed to apply pipeline config: {}", config);
            if(config.getSystem().getFailure().getAlterConfig() == null) {
                throw e;
            }
            final Config alterConfig = Config.load(
                    config.getSystem().getFailure().getAlterConfig(),
                    pipelineOptions.getContext(),
                    pipelineOptions.getFormat(),
                    args);
            return apply(pipeline, pipelineOptions, args, alterConfig, run);
        }
    }

    /**
     * Assembles the pipeline for a run: as {@link #apply(Pipeline, Config)}, unless the run has nothing to do
     * (see {@link #skipsRun}). What only checks or describes a config — a dry run, a validation — calls
     * {@code apply}, which assembles every module whatever the ranges are.
     */
    public static Map<String, MCollection> applyRun(final Pipeline pipeline, final Config config) {
        if(skipsRun(pipeline, config)) {
            return new HashMap<>();
        }
        return apply(pipeline, config);
    }

    /**
     * True when the run is skipped: the config declares {@code system.state} with {@code onEmpty: skip} and no
     * cursor moved. The pipeline is then given the trivial transform of an empty config and no module is
     * built, so nothing is read, written or committed. It is still a pipeline to run: a launcher that
     * submits no job at all is a failure on some platforms.
     */
    static boolean skipsRun(final Pipeline pipeline, final Config config) {
        if(!isSkippedRun(pipeline.getOptions(), config)) {
            return false;
        }
        final State state = config.getState();
        for(final Map.Entry<String, State.Range> entry : state.getCursors().entrySet()) {
            LOG.info("{}: cursor {} stays at {}", State.NAME, entry.getKey(), entry.getValue().from());
        }
        LOG.info("{}: no cursor moved and onEmpty is skip: nothing to do, {} is left as it is", State.NAME, state.getStore());
        pipeline.apply("Empty", Create.of("").withCoder(StringUtf8Coder.of()));
        return true;
    }

    /**
     * Whether a run of the config with these options is skipped, without touching a pipeline: for an entry
     * point that answers a skipped run itself instead of running the trivial pipeline (serve mode).
     */
    public static boolean isSkippedRun(final PipelineOptions options, final Config config) {
        final State state = config.getState();
        if(state == null || !state.skips()) {
            return false;
        }
        // system.state is for batch pipelines: left to the assembly, which refuses it (checkState). Skipped,
        // the config would be submitted as a streaming job that does nothing and does not end.
        return !OptionUtil.isStreaming(options);
    }

    public static Map<String, MCollection> apply(final Pipeline pipeline, final Config config) {

        final Map<String, MCollection> outputs = new HashMap<>();
        final Set<String> executedModuleNames = new HashSet<>();
        checkModuleNames(config);
        final Set<String> moduleNames = moduleNames(config);
        final Set<String> controlOutputModuleNames = controlOutputModuleNames(config);
        final Map<String, String> sinkModules = sinkModules(config);

        // the commit of system.state is a step like the others: built once what it waits on is built, and
        // registered under its name so that another step can wait on it
        final State state = config.getState();
        checkState(pipeline, config, state, moduleNames);
        if(state != null) {
            moduleNames.add(State.NAME);
        }

        final int size = moduleNames.size();

        try(final MErrorHandler errorHandler = MErrorHandler.createPipelineErrorHandler(pipeline, config)) {
            if(state != null) {
                // the commit counts the failure records of the steps it covers: every module notes what it routes
                errorHandler.tracking();
            }
            int preOutputSize = 0;
            while(preOutputSize < size) {
                setResult(pipeline, config.getSources(), outputs, executedModuleNames, controlOutputModuleNames, sinkModules, errorHandler);
                setResult(pipeline, config.getTransforms(), outputs, executedModuleNames, controlOutputModuleNames, sinkModules, errorHandler);
                setResult(pipeline, config.getSinks(), outputs, executedModuleNames, controlOutputModuleNames, sinkModules, errorHandler);
                setResult(pipeline, config.getActions(), outputs, executedModuleNames, controlOutputModuleNames, sinkModules, errorHandler);
                if(state != null) {
                    setStateResult(pipeline, config, state, outputs, executedModuleNames, sinkModules, moduleNames, errorHandler);
                }
                if(preOutputSize == executedModuleNames.size()) {
                    moduleNames.removeAll(executedModuleNames);
                    final String message = String.format("No input for modules: %s", String.join(",", moduleNames));
                    throw new IllegalModuleException("", "pipeline", message);
                }
                preOutputSize = executedModuleNames.size();
            }
        }

        return outputs;
    }

    private static void setResult(
            final Pipeline pipeline,
            final List<? extends ModuleConfig> moduleConfigs,
            final Map<String, MCollection> outputs,
            final Set<String> executedModuleNames,
            final Set<String> controlOutputModuleNames,
            final Map<String, String> sinkModules,
            final MErrorHandler errorHandler) {

        final List<ModuleConfig> notDoneModules = new ArrayList<>();
        for(final ModuleConfig moduleConfig : moduleConfigs) {
            // Skip null config(ketu comma)
            if(moduleConfig == null) {
                continue;
            }

            // Ignore if parameter ignore is true
            if(moduleConfig.getIgnore() != null && moduleConfig.getIgnore()) {
                continue;
            }

            // Skip already done module.
            if(executedModuleNames.contains(moduleConfig.getName())) {
                continue;
            }

            // Add queue if wait not done.
            final Set<String> waitNames = resolveWaitNames(
                    moduleConfig.getName(), moduleConfig.getModule(), moduleConfig.getWaits(), sinkModules, outputs, executedModuleNames);
            if(waitNames == null || !outputs.keySet().containsAll(waitNames)) {
                notDoneModules.add(moduleConfig);
                continue;
            }
            final List<MCollection> waits = waitNames
                    .stream()
                    .map(outputs::get)
                    .toList();

            // Add queue if sideInputs not done.
            if(!outputs.keySet().containsAll(moduleConfig.getSideInputs())) {
                notDoneModules.add(moduleConfig);
                continue;
            }
            final List<MCollection> sideInputs = moduleConfig.getSideInputs()
                    .stream()
                    .map(outputs::get)
                    .toList();

            // Add queue if inputs not done.
            final List<String> rawInputNames = switch (moduleConfig) {
                case TransformConfig transformConfig -> transformConfig.getInputs();
                case SinkConfig sinkConfig -> sinkConfig.getInputs();
                case ActionConfig actionConfig -> actionConfig.getInputs();
                default -> new ArrayList<String>();
            };

            final List<String> inputNames = resolveInputNames(rawInputNames, outputs, executedModuleNames);
            if(inputNames == null || !outputs.keySet().containsAll(inputNames)) {
                notDoneModules.add(moduleConfig);
                continue;
            }
            final List<MCollection> inputs = inputNames.stream()
                    .map(outputs::get)
                    .collect(Collectors.toList());

            lintControlPlaneInputs(moduleConfig, inputNames, controlOutputModuleNames);

            try {
                final MCollectionTuple output = switch (moduleConfig) {
                    case SourceConfig sourceConfig -> {
                        final Source source = Source.create(
                                sourceConfig, pipeline.getOptions(), waits, errorHandler);
                        yield pipeline
                                .begin()
                                .apply(moduleConfig.getName(), source);
                    }
                    case TransformConfig transformConfig -> {
                        if(containsInputTemplate(transformConfig, rawInputNames)) {
                            throw new IllegalModuleException(
                                    "assembly-time ${input.*} template is currently supported only for sink modules with wildcard inputs");
                        }
                        final Transform transform = Transform.create(
                                transformConfig, pipeline.getOptions(), waits, sideInputs, errorHandler);
                        final MCollectionTuple transformInput = inputs.isEmpty()
                                ? MCollectionTuple.empty(pipeline)
                                : MCollectionTuple.mergeCollection(inputs);
                        yield transformInput.apply(moduleConfig.getName(), transform);
                    }
                    case SinkConfig sinkConfig -> {
                        if(containsInputTemplate(sinkConfig, rawInputNames)) {
                            yield applyFanOutSinks(pipeline, sinkConfig, rawInputNames, inputs, waits, errorHandler);
                        }
                        final Sink sink = Sink.create(
                                sinkConfig, pipeline.getOptions(), waits, errorHandler);
                        final MCollectionTuple input = inputs.isEmpty()
                                ? MCollectionTuple.empty(pipeline)
                                : MCollectionTuple.mergeCollection(inputs);
                        yield input.apply(moduleConfig.getName(), sink);
                    }
                    case ActionConfig actionConfig -> {
                        final Action action = Action.create(
                                actionConfig, pipeline.getOptions(), waits, errorHandler);
                        final MCollectionTuple input = inputs.isEmpty()
                                ? MCollectionTuple.empty(pipeline)
                                : MCollectionTuple.mergeCollection(inputs);
                        yield input.apply(moduleConfig.getName(), action);
                    }
                    default -> throw new IllegalModuleException("Not supported config type: " + moduleConfig);
                };
                outputs.putAll(output.withSource(moduleConfig.getName()).asCollectionMap());
                executedModuleNames.add(moduleConfig.getName());

            } catch (final IllegalModuleException e) {
                throw new IllegalModuleException(moduleConfig.getName(), moduleConfig.getModule(), e.errorMessages, e.getCause());
            } catch (final Throwable e) {
                throw new IllegalModuleException(moduleConfig.getName(), moduleConfig.getModule(), e);
            }
        }

        if(notDoneModules.isEmpty()) {
            return;
        }
        if(notDoneModules.size() == moduleConfigs.size()) {
            return;
        }
        setResult(pipeline, notDoneModules, outputs, executedModuleNames, controlOutputModuleNames, sinkModules, errorHandler);
    }

    /**
     * In {@code waits}: every sink of the pipeline. It is how "all of them" is written where steps are
     * otherwise named one by one, so that a step meant to follow all the writes (a commit, a success
     * marker) does not miss a sink added later.
     */
    static final String WAITS_ALL_SINKS = State.WAITS_ALL_SINKS;

    /**
     * The names a step waits on, with {@link #WAITS_ALL_SINKS} replaced by the sinks it stands
     * for (the step itself excepted). Returns null while one of those sinks has not been built
     * yet, so the caller re-queues the step.
     * <p>
     * A sink that registers no result cannot be waited on, and the name does not quietly wait on
     * fewer sinks because of it: that is an error naming the sink.
     */
    private static Set<String> resolveWaitNames(
            final String stepName,
            final String stepModule,
            final Set<String> waits,
            final Map<String, String> sinkModules,
            final Map<String, MCollection> outputs,
            final Set<String> executedModuleNames) {

        if(!waits.contains(WAITS_ALL_SINKS)) {
            return waits;
        }
        final Set<String> waitNames = new LinkedHashSet<>(waits);
        waitNames.remove(WAITS_ALL_SINKS);

        final List<String> sinkNames = sinkModules.keySet().stream()
                .filter(name -> !name.equals(stepName))
                .toList();
        if(sinkNames.isEmpty()) {
            throw new IllegalModuleException(stepName, stepModule,
                    "waits: " + WAITS_ALL_SINKS + " stands for every sink of the pipeline, and there is no"
                            + (sinkModules.isEmpty() ? "" : " other") + " sink to wait on");
        }
        for(final String sinkName : sinkNames) {
            if(!executedModuleNames.contains(sinkName)) {
                return null;
            }
        }
        final List<String> withoutResult = sinkNames.stream()
                .filter(name -> !outputs.containsKey(name))
                .map(name -> name + " (module: " + sinkModules.get(name) + ")")
                .toList();
        if(!withoutResult.isEmpty()) {
            throw new IllegalModuleException(stepName, stepModule,
                    "waits: " + WAITS_ALL_SINKS + " cannot be used, because these sinks register no result to wait on: "
                            + String.join(", ", withoutResult)
                            + ". Name the sinks to wait on instead of " + WAITS_ALL_SINKS);
        }
        waitNames.addAll(sinkNames);
        return waitNames;
    }

    /**
     * What can be told about {@code system.state} before anything is built: it is for a batch pipeline, its
     * name is not taken, and every name of {@code state.waits} is a step of the pipeline. A step that waits
     * on the commit of a state the config does not declare is told here too.
     */
    private static void checkState(
            final Pipeline pipeline,
            final Config config,
            final State state,
            final Set<String> moduleNames) {

        if(state == null) {
            // Without a state the name is not the commit's: a module called system.state, or one called system
            // through a tagged output, registers it as it did before the name was reserved.
            final boolean registered = moduleNames.stream()
                    .anyMatch(name -> State.NAME.equals(name) || State.NAME.startsWith(name + "."));
            if(registered) {
                return;
            }
            final List<String> waiting = new ArrayList<>();
            for(final List<? extends ModuleConfig> modules : List.of(
                    config.getSources(), config.getTransforms(), config.getSinks(), config.getActions())) {
                modules.stream()
                        .filter(Objects::nonNull)
                        .filter(c -> c.getIgnore() == null || !c.getIgnore())
                        .filter(c -> c.getWaits().contains(State.NAME))
                        .forEach(c -> waiting.add(c.getName()));
            }
            if(!waiting.isEmpty()) {
                throw new IllegalModuleException("", "pipeline", "waits: " + State.NAME + " is the commit of"
                        + " system.state, which this config does not declare. Steps waiting on it: " + String.join(", ", waiting));
            }
            return;
        }
        if(moduleNames.contains(State.NAME)) {
            throw new IllegalModuleException(State.NAME, STATE_MODULE,
                    "the name " + State.NAME + " is the commit of system.state: rename the module of that name");
        }
        if(OptionUtil.isStreaming(pipeline.getOptions())) {
            throw new IllegalModuleException(State.NAME, STATE_MODULE,
                    "system.state is for batch pipelines: its range is fixed when the config is loaded and its"
                            + " commit fires once, when the steps it waits on have completed. A streaming job keeps its"
                            + " position in the runner's checkpoints");
        }
        final List<String> unknown = new ArrayList<>();
        for(final String wait : state.getWaits()) {
            if(!WAITS_ALL_SINKS.equals(wait) && State.owner(wait, moduleNames) == null) {
                unknown.add(wait);
            }
        }
        if(!unknown.isEmpty()) {
            throw new IllegalModuleException(State.NAME, STATE_MODULE,
                    "system.state.waits names no step of this pipeline (a module that is not ignored): "
                            + String.join(", ", unknown));
        }
    }

    private static final String STATE_MODULE = "state";

    /**
     * Builds the commit of {@code system.state} once every step {@code state.waits} names is built, gated on
     * their results, and registers its own result under {@link State#NAME}. Does nothing while one of them is
     * not built yet. A named step that registers no result is an error naming it, as in a module's waits.
     */
    private static void setStateResult(
            final Pipeline pipeline,
            final Config config,
            final State state,
            final Map<String, MCollection> outputs,
            final Set<String> executedModuleNames,
            final Map<String, String> sinkModules,
            final Set<String> moduleNames,
            final MErrorHandler errorHandler) {

        if(executedModuleNames.contains(State.NAME)) {
            return;
        }
        final Set<String> waitNames = resolveWaitNames(
                State.NAME, STATE_MODULE, new LinkedHashSet<>(state.getWaits()), sinkModules, outputs, executedModuleNames);
        if(waitNames == null) {
            return;
        }
        final List<String> withoutResult = new ArrayList<>();
        for(final String waitName : waitNames) {
            if(!executedModuleNames.contains(State.owner(waitName, moduleNames))) {
                return;
            }
            if(!outputs.containsKey(waitName)) {
                withoutResult.add(waitName);
            }
        }
        if(!withoutResult.isEmpty()) {
            throw new IllegalModuleException(State.NAME, STATE_MODULE,
                    "system.state.waits: these register no result to wait on: " + String.join(", ", withoutResult)
                            + ". The commit cannot tell when they have completed: name a step that registers a result");
        }
        final List<PCollection<?>> waits = new ArrayList<>();
        for(final String waitName : waitNames) {
            final MCollection wait = outputs.get(waitName);
            if(PCollection.IsBounded.UNBOUNDED.equals(wait.isBounded())) {
                throw new IllegalModuleException(State.NAME, STATE_MODULE,
                        "system.state is for batch pipelines: " + waitName + " never completes (it is unbounded), so"
                                + " the commit would never fire");
            }
            waits.add(wait.getCollection());
        }

        // The failure records of the steps the commit covers: the named ones and those upstream of them, all
        // built by now. Only a step that is not fail-fast routes any; a fanned-out sink routes under the names
        // of its instances (name.tag).
        final State.Coverage coverage = state.coverage(config);
        final Map<String, List<PCollection<BadRecord>>> failures = new LinkedHashMap<>();
        if(state.commits()) {
            for(final Map.Entry<String, List<PCollection<BadRecord>>> entry : errorHandler.getTracked().entrySet()) {
                final String owner = State.owner(entry.getKey(), moduleNames);
                if(owner != null && coverage.waited().contains(owner) && !entry.getValue().isEmpty()) {
                    failures.computeIfAbsent(owner, name -> new ArrayList<>()).addAll(entry.getValue());
                }
            }
        }

        final PCollection<MElement> result = pipeline.begin()
                .apply(State.NAME, new StateCommit(state, pipeline.getOptions().getJobName(), waits, failures));
        outputs.putAll(MCollectionTuple
                .of(result, StateCommit.createOutputSchema())
                .withSource(State.NAME)
                .asCollectionMap());
        executedModuleNames.add(State.NAME);

        // "the positions moved" means "the data reached the steps below", not "the job succeeded": said on every
        // assembly, so that a destination left out of state.waits does not go unnoticed
        for(final Map.Entry<String, State.Range> entry : state.getCursors().entrySet()) {
            LOG.info("{}: cursor {} from {} until {}{}", State.NAME, entry.getKey(), entry.getValue().from(),
                    entry.getValue().until(), entry.getValue().moved() ? "" : " (empty range)");
        }
        if(!state.commits()) {
            LOG.info("{}: commit is false: the positions are not stored, {} is left as it is", State.NAME, state.getStore());
        }
        LOG.info("{}: the commit to {} waits for: {}", State.NAME, state.getStore(), String.join(", ", coverage.waited()));
        if(!coverage.notWaited().isEmpty()) {
            LOG.info("{}: the commit does not wait for: {}. These can fail after the positions moved",
                    State.NAME, String.join(", ", coverage.notWaited()));
        }
        if(!failures.isEmpty() && state.commitsOverFailures()) {
            LOG.warn("{}: these steps the commit covers route records to the failure sinks: {}. onFailures is commit:"
                            + " a record they give up on goes to the failure sinks while the positions move on, and it"
                            + " is not read again by the next run. The commit does not wait for the failure sinks to"
                            + " have written it",
                    State.NAME, String.join(", ", failures.keySet()));
        } else if(!failures.isEmpty()) {
            LOG.info("{}: these steps the commit covers route records to the failure sinks: {}. When one of them"
                            + " gives up on a record, the positions are not committed and the job fails, whether or"
                            + " not the failure sinks have written the record by then",
                    State.NAME, String.join(", ", failures.keySet()));
        }
    }

    /** The sinks the pipeline builds (name to module), in the order of the config. */
    private static Map<String, String> sinkModules(final Config config) {
        final Map<String, String> sinkModules = new LinkedHashMap<>();
        config.getSinks().stream()
                .filter(Objects::nonNull)
                .filter(c -> c.getIgnore() == null || !c.getIgnore())
                .forEach(c -> sinkModules.put(c.getName(), c.getModule()));
        return sinkModules;
    }

    /**
     * Names of modules whose outputs are control records rather than data: every action
     * (their output is the execution result envelope) and every sink (their output is the
     * write result, e.g. written file paths).
     */
    private static Set<String> controlOutputModuleNames(final Config config) {
        final Set<String> names = new HashSet<>();
        names.addAll(config.getActions().stream()
                .filter(Objects::nonNull)
                .map(ActionConfig::getName)
                .collect(Collectors.toSet()));
        names.addAll(config.getSinks().stream()
                .filter(Objects::nonNull)
                .map(SinkConfig::getName)
                .collect(Collectors.toSet()));
        if(config.getState() != null) {
            // the result of the commit is the envelope record of an action
            names.add(State.NAME);
        }
        return names;
    }

    /**
     * Two-plane lint: data modules (transforms/sinks) should consume data outputs
     * (sources/transforms) via inputs; control records — action envelopes and sink results —
     * are meant for action inputs or waits. Deliberate crossings (e.g. aggregating a file list
     * before a summary notification) stay allowed, so this warns instead of failing.
     */
    private static void lintControlPlaneInputs(
            final ModuleConfig moduleConfig,
            final List<String> inputNames,
            final Set<String> controlOutputModuleNames) {

        if(!(moduleConfig instanceof TransformConfig) && !(moduleConfig instanceof SinkConfig)) {
            return;
        }
        for(final String inputName : inputNames) {
            final String sourceModuleName = inputName.contains(".")
                    ? inputName.substring(0, inputName.indexOf("."))
                    : inputName;
            if(controlOutputModuleNames.contains(sourceModuleName) || controlOutputModuleNames.contains(inputName)) {
                LOG.warn("module: {} consumes control records (output of: {}) as data inputs."
                                + " Control records (action envelopes, sink results) are meant for action inputs or waits;"
                                + " if this is deliberate (e.g. aggregating results before an action), you can ignore this warning",
                        moduleConfig.getName(), inputName);
            }
        }
    }

    /**
     * Expands wildcard inputs ({@code module.*}) into the tagged outputs the referenced module
     * registered. Returns null while a referenced module has not been built yet, so the caller
     * re-queues the module. Matching no output at all is a configuration error.
     */
    private static List<String> resolveInputNames(
            final List<String> inputNames,
            final Map<String, MCollection> outputs,
            final Set<String> executedModuleNames) {

        if(inputNames.stream().noneMatch(MPipeline::isWildcardInput)) {
            return inputNames;
        }
        final List<String> resolved = new ArrayList<>();
        for(final String inputName : inputNames) {
            if(!isWildcardInput(inputName)) {
                resolved.add(inputName);
                continue;
            }
            final String moduleName = inputName.substring(0, inputName.length() - 2);
            if(!executedModuleNames.contains(moduleName)) {
                return null;
            }
            final List<String> matched = outputs.keySet().stream()
                    .filter(name -> name.startsWith(moduleName + "."))
                    // failure streams are routed via outputFailure/failureSinks, not wildcards
                    .filter(name -> !name.equals(moduleName + ".failures"))
                    .sorted()
                    .toList();
            if(matched.isEmpty()) {
                throw new IllegalModuleException("", "pipeline",
                        "wildcard input: " + inputName + " matched no output of module: " + moduleName);
            }
            resolved.addAll(matched);
        }
        return resolved;
    }

    private static boolean isWildcardInput(final String inputName) {
        return inputName.endsWith(".*");
    }

    // The reserved ${input.*} namespace activates only when the module opted into wildcard
    // inputs; otherwise the text is left untouched for runtime per-element templating.
    private static boolean containsInputTemplate(
            final ModuleConfig config,
            final List<String> rawInputNames) {

        return rawInputNames.stream().anyMatch(MPipeline::isWildcardInput)
                && config.getParameters() != null
                && TemplateUtil.containsInputTemplate(config.getParameters().toString());
    }

    /**
     * Builds one sink instance per input collection, resolving ${input.*} expressions in the
     * parameters against that collection's assembly-time context (name, tag and attributes such
     * as the source table name). Instances are named {@code <sinkName>.<tag>}.
     *
     * <p>The results of the instances are flattened and registered under the sink's own name, so
     * that the fanned-out sink can be the target of {@code waits} (and of action {@code inputs})
     * like any other sink. This is all or nothing: when an instance registers no result, or the
     * instances' results cannot be flattened (their schemas, window functions or triggers differ),
     * the sink registers nothing — waiting on only some of the instances would release the waiter
     * while the others are still writing.
     */
    private static MCollectionTuple applyFanOutSinks(
            final Pipeline pipeline,
            final SinkConfig sinkConfig,
            final List<String> rawInputNames,
            final List<MCollection> inputs,
            final List<MCollection> waits,
            final MErrorHandler errorHandler) {

        final Map<String, String> tags = new LinkedHashMap<>();
        for(final MCollection input : inputs) {
            tags.put(input.getName(), inputTag(input.getName(), rawInputNames));
        }
        // tag collisions across different wildcards fall back to the unambiguous full input name
        final Set<String> duplicatedTags = tags.values().stream()
                .filter(tag -> Collections.frequency(new ArrayList<>(tags.values()), tag) > 1)
                .collect(Collectors.toSet());

        final List<PCollection<MElement>> results = new ArrayList<>();
        Schema resultSchema = null;
        String noResultReason = null;
        // the instances do register results, which cannot be put together: worth a warning
        boolean resultsDiffer = false;
        for(final MCollection input : inputs) {
            final String tag = tags.get(input.getName());
            final String suffix = duplicatedTags.contains(tag) ? input.getName() : tag;
            final String childName = sinkConfig.getName() + "." + suffix;

            final Map<String, Object> context = new LinkedHashMap<>(input.getAttributes());
            context.put("name", input.getName());
            context.put("tag", tag);

            final SinkConfig childConfig = copySinkConfigForInput(sinkConfig, input.getName(), childName, context);
            final Sink sink = Sink.create(childConfig, pipeline.getOptions(), waits, errorHandler);
            final MCollectionTuple output = MCollectionTuple
                    .mergeCollection(List.of(input))
                    .apply(childName, sink);
            LOG.info("sink module: {} fanned out to: {} for input: {}", sinkConfig.getName(), childName, input.getName());

            if(noResultReason != null) {
                continue;
            }
            if(!output.has(MCollectionTuple.TAG_DEFAULT)) {
                noResultReason = "instance " + childName + " registers no result";
            } else if(output.getSchema(MCollectionTuple.TAG_DEFAULT) == null) {
                noResultReason = "the result of instance " + childName + " has no schema";
            } else if(resultSchema != null
                    && !resultSchema.toJsonObject().equals(output.getSchema(MCollectionTuple.TAG_DEFAULT).toJsonObject())) {
                noResultReason = "the result schema of instance " + childName + " differs from the other instances'";
                resultsDiffer = true;
            } else if(!results.isEmpty()
                    && !isFlattenable(results.getFirst(), output.get(MCollectionTuple.TAG_DEFAULT))) {
                noResultReason = "the result of instance " + childName
                        + " is windowed or triggered differently from the other instances'";
                resultsDiffer = true;
            } else {
                resultSchema = output.getSchema(MCollectionTuple.TAG_DEFAULT);
                results.add(output.get(MCollectionTuple.TAG_DEFAULT));
            }
        }

        if(noResultReason != null || results.isEmpty()) {
            if(resultsDiffer) {
                LOG.warn("sink module: {} registers no result, so it cannot be waited on: {}", sinkConfig.getName(), noResultReason);
            } else if(noResultReason != null) {
                LOG.info("sink module: {} registers no result, so it cannot be waited on: {}", sinkConfig.getName(), noResultReason);
            }
            return MCollectionTuple.empty(pipeline);
        }
        final PCollection<MElement> result = results.size() == 1
                ? results.getFirst()
                : PCollectionList.of(results).apply(sinkConfig.getName(), Flatten.pCollections());
        return MCollectionTuple.of(result, resultSchema);
    }

    // What Flatten.pCollections() requires of its inputs, each against the first one: it throws
    // on a window function or a trigger that is not compatible.
    private static boolean isFlattenable(final PCollection<?> first, final PCollection<?> other) {
        final WindowingStrategy<?, ?> strategy = first.getWindowingStrategy();
        final WindowingStrategy<?, ?> otherStrategy = other.getWindowingStrategy();
        return strategy.getWindowFn().isCompatible(otherStrategy.getWindowFn())
                && strategy.getTrigger().isCompatible(otherStrategy.getTrigger());
    }

    // The tag is the wildcard-matched part of the collection name ("Users" for "db.Users" via
    // "db.*"); inputs listed explicitly keep their full name.
    private static String inputTag(final String inputName, final List<String> rawInputNames) {
        for(final String rawInputName : rawInputNames) {
            if(!isWildcardInput(rawInputName)) {
                continue;
            }
            final String moduleName = rawInputName.substring(0, rawInputName.length() - 2);
            if(inputName.startsWith(moduleName + ".")) {
                return inputName.substring(moduleName.length() + 1);
            }
        }
        return inputName;
    }

    private static SinkConfig copySinkConfigForInput(
            final SinkConfig config,
            final String inputName,
            final String childName,
            final Map<String, Object> context) {

        final Gson gson = new Gson();
        final JsonObject json = gson.toJsonTree(config).getAsJsonObject();
        json.addProperty("name", childName);
        final JsonArray inputsArray = new JsonArray();
        inputsArray.add(inputName);
        json.add("inputs", inputsArray);
        json.remove("input");
        if(json.has("parameters") && json.get("parameters").isJsonObject()) {
            json.add("parameters", resolveInputTemplates(json.get("parameters"), context));
        }
        return gson.fromJson(json, SinkConfig.class);
    }

    // Walks the parameters tree and resolves ${input.*} expressions in string leaves; every
    // other ${...} survives for runtime templating.
    private static JsonElement resolveInputTemplates(final JsonElement json, final Map<String, Object> context) {
        if(json.isJsonPrimitive() && json.getAsJsonPrimitive().isString()) {
            final String text = json.getAsString();
            if(TemplateUtil.containsInputTemplate(text)) {
                return new JsonPrimitive(TemplateUtil.executeInputTemplate(text, context));
            }
            return json;
        } else if(json.isJsonArray()) {
            final JsonArray array = new JsonArray();
            for(final JsonElement element : json.getAsJsonArray()) {
                array.add(resolveInputTemplates(element, context));
            }
            return array;
        } else if(json.isJsonObject()) {
            final JsonObject object = new JsonObject();
            for(final Map.Entry<String, JsonElement> entry : json.getAsJsonObject().entrySet()) {
                object.add(entry.getKey(), resolveInputTemplates(entry.getValue(), context));
            }
            return object;
        }
        return json;
    }

    /**
     * A name identifies one module: outputs are registered and referenced by it. Two modules of one name
     * used to surface as "No input for modules" (or as a module silently not built).
     */
    private static void checkModuleNames(final Config config) {
        final Map<String, List<String>> kindsOfName = new LinkedHashMap<>();
        final Map<String, List<? extends ModuleConfig>> modulesOfKind = new LinkedHashMap<>();
        modulesOfKind.put("source", config.getSources());
        modulesOfKind.put("transform", config.getTransforms());
        modulesOfKind.put("sink", config.getSinks());
        modulesOfKind.put("action", config.getActions());
        for(final Map.Entry<String, List<? extends ModuleConfig>> entry : modulesOfKind.entrySet()) {
            for(final ModuleConfig module : entry.getValue()) {
                if(module == null || module.getName() == null || Boolean.TRUE.equals(module.getIgnore())) {
                    continue;
                }
                kindsOfName.computeIfAbsent(module.getName(), k -> new ArrayList<>()).add(entry.getKey());
            }
        }
        final List<String> duplicates = new ArrayList<>();
        for(final Map.Entry<String, List<String>> entry : kindsOfName.entrySet()) {
            if(entry.getValue().size() > 1) {
                duplicates.add("`" + entry.getKey() + "` (" + String.join(", ", entry.getValue()) + ")");
            }
        }
        if(!duplicates.isEmpty()) {
            throw new IllegalModuleException("", "pipeline", "Module names must be unique across sources, transforms, sinks and actions; declared more than once: "
                    + String.join(", ", duplicates));
        }
    }

    private static Set<String> moduleNames(final Config config) {
        final Set<String> moduleNames = new HashSet<>();
        moduleNames.addAll(config.getSources().stream()
                .filter(Objects::nonNull)
                .filter(c -> c.getIgnore() == null || !c.getIgnore())
                .map(SourceConfig::getName)
                .collect(Collectors.toSet()));
        moduleNames.addAll(config.getTransforms().stream()
                .filter(Objects::nonNull)
                .filter(c -> c.getIgnore() == null || !c.getIgnore())
                .map(TransformConfig::getName)
                .collect(Collectors.toSet()));
        moduleNames.addAll(config.getSinks().stream()
                .filter(Objects::nonNull)
                .filter(c -> c.getIgnore() == null || !c.getIgnore())
                .map(SinkConfig::getName)
                .collect(Collectors.toSet()));
        moduleNames.addAll(config.getActions().stream()
                .filter(Objects::nonNull)
                .filter(c -> c.getIgnore() == null || !c.getIgnore())
                .map(ActionConfig::getName)
                .collect(Collectors.toSet()));
        return moduleNames;
    }

}
