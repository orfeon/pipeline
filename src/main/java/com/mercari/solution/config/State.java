package com.mercari.solution.config;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.mercari.solution.util.TemplateUtil;
import com.mercari.solution.util.cloud.VersionedObjectStore;
import com.mercari.solution.util.domain.file.JsonUtil;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * {@code system.state} as one config load resolved it (docs/design/incremental-state.md §3): for each cursor
 * the range this run takes — {@code from}, the position the last run committed, and {@code until}, the
 * position this run commits — together with what the commit needs: the generation of the store object the
 * positions were read from, and an id of this run.
 * <p>
 * The load reads the store once. {@code ${state.<cursor>.from}} and {@code ${state.<cursor>.until}} are then
 * substituted over the config text, as {@code ${args.*}} are, so every module sees two literals. Nothing is
 * written here: the commit is a step of the pipeline ({@code module/StateCommit}), gated on the steps
 * {@code state.waits} names, and it writes the store on the condition that the object is still at the
 * generation this load read.
 * <p>
 * A position read from the store is a value the config does not author, as the content {@code utils.storage}
 * reads is ({@link ArgsStorage}), and it is held to the same rule — a plain value
 * ({@link Config#isPlainArgText}) of at most {@value #MAX_POSITION_BYTES} bytes — and to the cursor's type.
 */
public final class State implements Serializable {

    /** The name the commit step is known by: in {@code waits}, in the outputs of the pipeline, in messages. */
    public static final String NAME = "system.state";

    /** The reserved name of {@code waits} that stands for every sink (the same one as in a module's waits). */
    public static final String WAITS_ALL_SINKS = "sinks.*";

    /** A position is a value, not a document. */
    static final int MAX_POSITION_BYTES = 4096;

    /** The store object holds the positions and a few lines about the run that committed them. */
    public static final int MAX_DOCUMENT_BYTES = 65536;

    /** Of those, what a load leaves for what only the commit knows: the job name. */
    static final int RUN_RESERVE_BYTES = 1024;

    static final int VERSION = 1;

    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{state\\.([A-Za-z_][A-Za-z0-9_]*)\\.([^}]*)\\}");

    /**
     * The range of one cursor: from {@code from} (the position committed before this run, or the cursor's
     * {@code initial}) to {@code until} (the position this run commits).
     */
    public record Range(StateConfig.Type type, String from, String until) implements Serializable {

        /** False when the range is empty: the run has nothing to move this position to. */
        public boolean moved() {
            return type.compare(from, until) != 0;
        }

    }

    /**
     * The store object as a commit wrote it.
     *
     * @param cursors     the committed positions
     * @param runId       the id of the run that committed them, null when the object does not say
     * @param jobName     the job name of that run, null when the object does not say
     * @param committedAt when it committed, null when the object does not say
     */
    public record Document(Map<String, String> cursors, String runId, String jobName, String committedAt) {}

    private final String store;
    private final long generation;
    private final String runId;
    private final List<String> waits;
    private final LinkedHashMap<String, Range> cursors;
    /** The positions the store holds for cursors this config does not declare: a commit keeps them. */
    private final LinkedHashMap<String, String> carried;
    private final boolean skipsEmpty;
    private final boolean commits;
    private final boolean commitsOverFailures;

    private State(
            final String store,
            final long generation,
            final String runId,
            final LinkedHashMap<String, Range> cursors,
            final LinkedHashMap<String, String> carried,
            final StateConfig declaration) {

        this(store, generation, runId, List.copyOf(declaration.getWaits()), cursors, carried,
                declaration.skipsEmpty(), declaration.commits(), declaration.commitsOverFailures());
    }

    private State(
            final String store,
            final long generation,
            final String runId,
            final List<String> waits,
            final LinkedHashMap<String, Range> cursors,
            final LinkedHashMap<String, String> carried,
            final boolean skipsEmpty,
            final boolean commits,
            final boolean commitsOverFailures) {

        this.store = store;
        this.generation = generation;
        this.runId = runId;
        this.waits = waits;
        this.cursors = cursors;
        this.carried = carried;
        this.skipsEmpty = skipsEmpty;
        this.commits = commits;
        this.commitsOverFailures = commitsOverFailures;
    }

    public String getStore() {
        return store;
    }

    /** The generation of the store object as this load read it, {@link VersionedObjectStore#NOT_EXISTS} when there was none. */
    public long getGeneration() {
        return generation;
    }

    public String getRunId() {
        return runId;
    }

    public List<String> getWaits() {
        return waits;
    }

    public Map<String, Range> getCursors() {
        return cursors;
    }

    /** False when no cursor moved: there is nothing to commit. */
    public boolean moved() {
        return cursors.values().stream().anyMatch(Range::moved);
    }

    /**
     * True when a run of this state does nothing: no cursor moved and the state says {@code onEmpty: skip}.
     * It is for a cursor that is substituted into a name — the partition a run reads — where an empty range
     * still names something, which is not complete yet.
     */
    public boolean skips() {
        return skipsEmpty && !moved();
    }

    /**
     * False when this run stores no position ({@code commit: false}): it takes the ranges the positions give
     * and leaves the store as it is. The commit step is still a step, which completes without writing.
     */
    public boolean commits() {
        return commits;
    }

    /**
     * True when the positions are committed although a step the commit covers routed records to the failure
     * sinks ({@code onFailures: commit}): for a pipeline whose dead letter is replayed by other means.
     */
    public boolean commitsOverFailures() {
        return commitsOverFailures;
    }

    static boolean isDeclared(final JsonObject configJson) {
        return configJson.has("system") && configJson.get("system").isJsonObject()
                && configJson.getAsJsonObject("system").has("state")
                && !configJson.getAsJsonObject("system").get("state").isJsonNull();
    }

    /**
     * Args are resolved before the state, which is what lets the store path and {@code next} use them. The
     * other way round does not exist, and is said here: left to the template engine, an arg that reads
     * {@code ${state.*}} fails as an undefined variable.
     *
     * @param loadArgs the args passed at load, which override the declared ones; null when there are none
     * @param inherits true for an imported config whose modules read the state of the config that imports it
     */
    static void checkArgs(final JsonObject declared, final Map<String, String> loadArgs, final boolean inherits) {
        if(!isDeclared(declared) && !inherits) {
            return;
        }
        // the args as they are resolved: those the config declares, overridden by those passed at load
        final Map<String, String> args = Config.declaredArgs(declared);
        if(loadArgs != null) {
            args.putAll(loadArgs);
        }
        for(final Map.Entry<String, String> entry : args.entrySet()) {
            if(entry.getValue() != null && entry.getValue().contains("${state.")) {
                throw new IllegalArgumentException("args." + entry.getKey() + " reads ${state.*}: args are resolved"
                        + " before the state and cannot read it. Write ${state.<cursor>.from} /"
                        + " ${state.<cursor>.until} where the arg is used");
            }
        }
    }

    /**
     * Resolves the {@code system.state} of a config whose args are substituted already. Null when the config
     * declares none.
     *
     * @param env      the environment of the process that loads the config, for the number of tasks of its job
     * @param imported true for a config that {@code system.imports} of another brings in
     */
    static State load(final JsonObject configJson, final Map<String, String> env, final boolean imported) {
        if(!isDeclared(configJson)) {
            return null;
        }
        if(imported) {
            // an import can be shared by several pipelines, which would then share one position
            throw new IllegalArgumentException("system.state is declared by the config that is run, not by a config"
                    + " read through system.imports: the positions belong to one pipeline");
        }
        final JsonElement stateJson = configJson.getAsJsonObject("system").get("state");
        if(!stateJson.isJsonObject()) {
            throw new IllegalArgumentException("system.state must be a mapping (store, waits, cursors)");
        }
        final StateConfig declaration;
        try {
            declaration = new Gson().fromJson(stateJson, StateConfig.class);
        } catch (final RuntimeException e) {
            throw new IllegalArgumentException("system.state is not what it has to be (store: a path, waits: a list of"
                    + " names, cursors: a mapping of name to type / initial / next): " + e.getMessage(), e);
        }
        final List<String> errorMessages = declaration.validate();
        if(!errorMessages.isEmpty()) {
            throw new IllegalArgumentException(String.join(", ", errorMessages));
        }

        final Integer tasks = ArgsEnv.taskCount(env);
        if(tasks != null && tasks > 1) {
            // every task loads the config on its own: each would take a range of its own clock, and each would
            // commit without knowing whether the others are done
            throw new IllegalArgumentException("system.state cannot be used in a job that runs several tasks (this"
                    + " process is one of " + tasks + "): each task would decide a range and commit it on its own."
                    + " Run the pipeline as a single task");
        }

        final VersionedObjectStore.Snapshot snapshot;
        try {
            snapshot = VersionedObjectStore.of(declaration.getStore()).read(declaration.getStore(), MAX_DOCUMENT_BYTES);
        } catch (final IOException | RuntimeException e) {
            throw new IllegalArgumentException("system.state: failed to read " + declaration.getStore() + ": " + e.getMessage(), e);
        }
        final Map<String, String> committed;
        if(!snapshot.exists()) {
            // no run has committed yet
            committed = Map.of();
        } else if(snapshot.bytes() == null) {
            throw new IllegalArgumentException("system.state: " + declaration.getStore() + " is larger than "
                    + MAX_DOCUMENT_BYTES + " bytes: it is not a state object");
        } else {
            try {
                committed = parseDocument(snapshot.text()).cursors();
            } catch (final IllegalArgumentException e) {
                throw new IllegalArgumentException("system.state: " + declaration.getStore() + " " + e.getMessage());
            }
        }

        final LinkedHashMap<String, Range> cursors = new LinkedHashMap<>();
        for(final Map.Entry<String, StateConfig.Cursor> entry : declaration.getCursors().entrySet()) {
            final String prefix = "system.state.cursors." + entry.getKey();
            final StateConfig.Cursor cursor = entry.getValue();
            final StateConfig.Type type = cursor.getType();

            final String initial = cursor.getInitial().strip();
            checkPosition(prefix + ".initial", initial, type, true);

            final String from;
            if(committed.containsKey(entry.getKey())) {
                from = committed.get(entry.getKey()).strip();
                // the stored position stays out of the message: it is not the config author's
                checkPosition("system.state: the position of cursor " + entry.getKey() + " stored in "
                        + declaration.getStore(), from, type, false);
            } else {
                from = initial;
            }

            final String until;
            if(TemplateUtil.isTemplateText(cursor.getNext())) {
                final Map<String, Object> data = new LinkedHashMap<>();
                data.put("from", from);
                try {
                    until = TemplateUtil.executeStrictTemplate(cursor.getNext(), data).strip();
                } catch (final RuntimeException e) {
                    throw new IllegalArgumentException(prefix + ".next could not be evaluated. It reads the position"
                            + " committed before this run as ${from}, and the utils functions; an arg is written"
                            + " ${args.<name>}. Cause: " + rootMessage(e), e);
                }
            } else {
                until = cursor.getNext().strip();
            }
            checkPosition(prefix + ".next", until, type, true);

            if(type.compare(from, until) > 0) {
                throw new IllegalArgumentException(prefix + ".next is " + until + ", which is before the position"
                        + " committed before this run (" + from + "): a run does not move a position back."
                        + " Nothing was run");
            }
            cursors.put(entry.getKey(), new Range(type, from, until));
        }

        final LinkedHashMap<String, String> carried = new LinkedHashMap<>();
        for(final Map.Entry<String, String> entry : committed.entrySet()) {
            if(!cursors.containsKey(entry.getKey())) {
                carried.put(entry.getKey(), entry.getValue());
            }
        }

        final State state = new State(declaration.getStore(), snapshot.generation(), UUID.randomUUID().toString(),
                cursors, carried, declaration);
        // A commit must not write an object the next load refuses: every position is within its limit, and
        // together (each cursor twice, with the positions kept for cursors not declared here) they may not be.
        final int size = state.document(null, Instant.EPOCH).length;
        if(size > MAX_DOCUMENT_BYTES - RUN_RESERVE_BYTES) {
            throw new IllegalArgumentException("system.state: with the positions of this run " + declaration.getStore()
                    + " would hold " + size + " bytes, and a state object holds at most "
                    + (MAX_DOCUMENT_BYTES - RUN_RESERVE_BYTES) + " before the job name is added: the next run could"
                    + " not read it. Keep fewer cursors in one store, or shorter positions");
        }
        return state;
    }

    /**
     * A position has to be what the next run can read back: a plain value of bounded size, of the cursor's type.
     *
     * @param quote whether the message may show the position (one the config authors) or not (one read from the store)
     */
    private static void checkPosition(final String what, final String position, final StateConfig.Type type, final boolean quote) {
        final String shown = quote ? ": " + position : "";
        if(position.isEmpty()) {
            throw new IllegalArgumentException(what + " is empty");
        }
        if(position.getBytes(StandardCharsets.UTF_8).length > MAX_POSITION_BYTES) {
            throw new IllegalArgumentException(what + " is larger than " + MAX_POSITION_BYTES + " bytes: a position is one value");
        }
        if(!Config.isPlainArgText(position)) {
            throw new IllegalArgumentException(what + " must be a plain value: a position is read into the config"
                    + " text and must not hold any of " + Config.NON_PLAIN_ARG_CHARACTERS + (quote ? shown : ""));
        }
        try {
            type.parse(position);
        } catch (final IllegalArgumentException e) {
            throw new IllegalArgumentException(what + " is " + e.getMessage() + shown
                    + (type == StateConfig.Type.timestamp ? ". A cursor is a timestamp unless its type says otherwise"
                    + " (date, integer, string)" : ""));
        }
    }

    private static String rootMessage(final Throwable e) {
        Throwable root = e;
        while(root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getMessage();
    }

    /**
     * Substitutes {@code ${state.<cursor>.from}} and {@code ${state.<cursor>.until}} over the config text.
     * Only those exact names are placeholders. A reference to a cursor this state does not hold, or to another
     * field of one it holds, is an error and not left for a module to stumble on.
     */
    JsonObject substitute(final JsonObject configJson) {
        String configText = configJson.toString();
        for(final Map.Entry<String, Range> entry : cursors.entrySet()) {
            configText = replace(configText, "${state." + entry.getKey() + ".from}", entry.getValue().from());
            configText = replace(configText, "${state." + entry.getKey() + ".until}", entry.getValue().until());
        }
        final Set<String> unknown = new LinkedHashSet<>();
        final Matcher matcher = PLACEHOLDER.matcher(configText);
        while(matcher.find()) {
            final boolean cursor = cursors.containsKey(matcher.group(1));
            final boolean field = "from".equals(matcher.group(2)) || "until".equals(matcher.group(2));
            if(cursor || field) {
                unknown.add(matcher.group());
            }
        }
        if(!unknown.isEmpty()) {
            throw new IllegalArgumentException("system.state has no value for " + String.join(", ", unknown)
                    + ". The cursors are " + String.join(", ", cursors.keySet()) + ", each read as"
                    + " ${state.<cursor>.from} and ${state.<cursor>.until}");
        }
        return JsonUtil.fromJson(configText, JsonObject.class);
    }

    private static String replace(final String configText, final String placeholder, final String value) {
        // the placeholder sits inside JSON text: the value is escaped as JSON string content
        final String json = new Gson().toJson(value);
        return configText.replace(placeholder, json.substring(1, json.length() - 1));
    }

    /**
     * The store object this run commits: every cursor at its {@code until}, the positions of cursors this
     * config does not declare as they were, and the run that committed.
     */
    public byte[] document(final String jobName, final Instant committedAt) {
        final JsonObject positions = new JsonObject();
        carried.forEach(positions::addProperty);
        final JsonObject from = new JsonObject();
        for(final Map.Entry<String, Range> entry : cursors.entrySet()) {
            positions.addProperty(entry.getKey(), entry.getValue().until());
            from.addProperty(entry.getKey(), entry.getValue().from());
        }
        final JsonObject run = new JsonObject();
        run.addProperty("id", runId);
        if(jobName != null) {
            run.addProperty("jobName", jobName);
        }
        run.add("from", from);
        run.addProperty("committedAt", committedAt.toString());

        final JsonObject document = new JsonObject();
        document.addProperty("version", VERSION);
        document.add("cursors", positions);
        document.add("run", run);
        return document.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Reads a store object. Throws IllegalArgumentException, with a message that continues "the object ...",
     * when the text is not one this build can read. The content is never part of the message.
     */
    public static Document parseDocument(final String text) {
        final JsonObject json;
        try {
            final JsonElement element = JsonParser.parseString(text);
            if(!element.isJsonObject()) {
                throw new IllegalArgumentException("is not a state object (a JSON object with version and cursors)");
            }
            json = element.getAsJsonObject();
        } catch (final RuntimeException e) {
            throw new IllegalArgumentException("is not a state object (a JSON object with version and cursors)");
        }
        if(!json.has("version") || !json.get("version").isJsonPrimitive()
                || !json.getAsJsonPrimitive("version").isNumber()) {
            throw new IllegalArgumentException("is not a state object: it has no version");
        }
        final int version;
        try {
            // exact: 1.5 is not version 1
            version = json.get("version").getAsBigDecimal().intValueExact();
        } catch (final RuntimeException e) {
            throw new IllegalArgumentException("is not a state object: its version is not a whole number");
        }
        if(version != VERSION) {
            throw new IllegalArgumentException("is a state object of version " + version + ", and this build reads"
                    + " version " + VERSION);
        }
        if(!json.has("cursors") || !json.get("cursors").isJsonObject()) {
            throw new IllegalArgumentException("is not a state object: it has no cursors");
        }
        final Map<String, String> cursors = new LinkedHashMap<>();
        for(final Map.Entry<String, JsonElement> entry : json.getAsJsonObject("cursors").entrySet()) {
            if(!entry.getValue().isJsonPrimitive()) {
                throw new IllegalArgumentException("is not a state object: the position of cursor " + entry.getKey()
                        + " is not a value");
            }
            cursors.put(entry.getKey(), entry.getValue().getAsString());
        }
        final JsonObject run = json.has("run") && json.get("run").isJsonObject() ? json.getAsJsonObject("run") : null;
        return new Document(cursors, text(run, "id"), text(run, "jobName"), text(run, "committedAt"));
    }

    private static String text(final JsonObject json, final String name) {
        if(json == null || !json.has(name) || !json.get(name).isJsonPrimitive()) {
            return null;
        }
        return json.get(name).getAsString();
    }

    /**
     * What the commit covers, told from the config alone.
     *
     * @param waited    the steps named in {@code state.waits} ({@code sinks.*} as the sinks it stands for) and
     *                  every step upstream of them: what has completed when the positions move
     * @param notWaited the sinks and actions that are not among them: they can still be running, and can
     *                  still fail, after the positions moved
     * @param after     the steps that wait on the commit themselves
     * @param routing   the waited steps declared {@code failFast: false}: a record such a step gives up on goes
     *                  to the failure sinks while the positions move on
     */
    public record Coverage(List<String> waited, List<String> notWaited, List<String> after, List<String> routing) {}

    public Coverage coverage(final Config config) {
        final Map<String, ModuleConfig> modules = new LinkedHashMap<>();
        final Set<String> sinks = new LinkedHashSet<>();
        final Set<String> steps = new LinkedHashSet<>();
        for(final Collection<? extends ModuleConfig> kind : List.of(
                nullSafe(config.getSources()), nullSafe(config.getTransforms()),
                nullSafe(config.getSinks()), nullSafe(config.getActions()))) {
            for(final ModuleConfig module : kind) {
                if(module == null || module.getName() == null || Boolean.TRUE.equals(module.getIgnore())) {
                    continue;
                }
                modules.put(module.getName(), module);
                if(module instanceof SinkConfig) {
                    sinks.add(module.getName());
                }
                if(module instanceof SinkConfig || module instanceof ActionConfig) {
                    steps.add(module.getName());
                }
            }
        }

        final Map<String, Set<String>> dependencies = new LinkedHashMap<>();
        for(final ModuleConfig module : modules.values()) {
            final Set<String> references = new LinkedHashSet<>(module.getWaits());
            references.addAll(module.getSideInputs());
            switch (module) {
                case TransformConfig transform -> references.addAll(nullSafe(transform.getInputs()));
                case SinkConfig sink -> references.addAll(nullSafe(sink.getInputs()));
                case ActionConfig action -> references.addAll(nullSafe(action.getInputs()));
                default -> {}
            }
            dependencies.put(module.getName(), owners(references, module.getName(), modules.keySet(), sinks));
        }

        final Set<String> waited = closure(owners(waits, NAME, modules.keySet(), sinks), dependencies);
        waited.remove(NAME);

        final List<String> after = new ArrayList<>();
        for(final String name : modules.keySet()) {
            if(closure(dependencies.get(name), dependencies).contains(NAME)) {
                after.add(name);
            }
        }
        final List<String> notWaited = steps.stream()
                .filter(name -> !waited.contains(name) && !after.contains(name))
                .toList();
        final List<String> routing = waited.stream()
                .filter(name -> Boolean.FALSE.equals(modules.get(name).getFailFast()))
                .toList();
        return new Coverage(List.copyOf(waited), notWaited, after, routing);
    }

    private static <T> Collection<T> nullSafe(final Collection<T> collection) {
        return collection == null ? List.of() : collection;
    }

    /** The steps a list of references ({@code name}, {@code name.tag}, {@code name.*}, {@code sinks.*}) names. */
    private static Set<String> owners(
            final Collection<String> references,
            final String self,
            final Set<String> modules,
            final Set<String> sinks) {

        final Set<String> owners = new LinkedHashSet<>();
        for(final String reference : references) {
            if(reference == null) {
                continue;
            }
            if(WAITS_ALL_SINKS.equals(reference)) {
                sinks.stream().filter(name -> !name.equals(self)).forEach(owners::add);
                continue;
            }
            final String owner = owner(reference, modules);
            if(owner != null) {
                owners.add(owner);
            }
        }
        return owners;
    }

    /**
     * The step an output name belongs to: the step of that name, or the one whose tagged output
     * ({@code name.tag}) or wildcard ({@code name.*}) it is. Null when it belongs to none.
     */
    public static String owner(final String reference, final Set<String> modules) {
        if(NAME.equals(reference) || modules.contains(reference)) {
            return reference;
        }
        String owner = null;
        for(final String module : modules) {
            if(reference.startsWith(module + ".") && (owner == null || module.length() > owner.length())) {
                owner = module;
            }
        }
        return owner;
    }

    private static Set<String> closure(final Set<String> start, final Map<String, Set<String>> dependencies) {
        final Set<String> reached = new LinkedHashSet<>();
        final Deque<String> queue = new ArrayDeque<>(start);
        while(!queue.isEmpty()) {
            final String name = queue.poll();
            if(reached.add(name)) {
                queue.addAll(Objects.requireNonNullElse(dependencies.get(name), Set.of()));
            }
        }
        return reached;
    }

    /** The state as a report shows it: the range of each cursor, where it is kept, and what the commit covers. */
    public JsonObject toJson(final Config config) {
        final JsonObject json = new JsonObject();
        json.addProperty("store", store);
        json.addProperty("generation", generation);
        json.addProperty("exists", generation != VersionedObjectStore.NOT_EXISTS);
        final JsonObject ranges = new JsonObject();
        for(final Map.Entry<String, Range> entry : cursors.entrySet()) {
            final JsonObject range = new JsonObject();
            range.addProperty("type", entry.getValue().type().name());
            range.addProperty("from", entry.getValue().from());
            range.addProperty("until", entry.getValue().until());
            range.addProperty("moved", entry.getValue().moved());
            ranges.add(entry.getKey(), range);
        }
        json.add("cursors", ranges);
        json.addProperty("skipped", skips());
        json.addProperty("commit", commits);
        json.addProperty("onFailures", commitsOverFailures ? StateConfig.ON_FAILURES_COMMIT : StateConfig.ON_FAILURES_REFUSE);
        json.add("waits", array(waits));
        final Coverage coverage = coverage(config);
        json.add("waited", array(coverage.waited()));
        json.add("notWaited", array(coverage.notWaited()));
        json.add("after", array(coverage.after()));
        json.add("failFastFalse", array(coverage.routing()));
        return json;
    }

    private static JsonArray array(final Collection<String> values) {
        final JsonArray array = new JsonArray();
        values.forEach(array::add);
        return array;
    }

    /** The lines of a report about the state: what a dry run prints. */
    public List<String> describe(final Config config) {
        final List<String> lines = new ArrayList<>();
        lines.add("state " + store + (generation == VersionedObjectStore.NOT_EXISTS
                ? ": not written yet, every cursor starts from its initial position"
                : ": read at generation " + generation));
        for(final Map.Entry<String, Range> entry : cursors.entrySet()) {
            lines.add("  cursor " + entry.getKey() + ": from " + entry.getValue().from() + " until " + entry.getValue().until()
                    + (entry.getValue().moved() ? "" : " (empty range)"));
        }
        if(!moved()) {
            lines.add(skips()
                    ? "  no cursor moves: a run is skipped (onEmpty: skip), nothing is read, written or committed"
                    : "  no cursor moves: the run takes empty ranges and the commit writes nothing");
        }
        final Coverage coverage = coverage(config);
        if(!commits) {
            lines.add("  the positions are NOT committed (commit: false): the store is left as it is");
        }
        lines.add("  the commit waits for: " + String.join(", ", coverage.waited()));
        if(!coverage.notWaited().isEmpty()) {
            lines.add("  the commit does NOT wait for: " + String.join(", ", coverage.notWaited())
                    + " (these can fail after the positions moved)");
        }
        if(!coverage.after().isEmpty()) {
            lines.add("  after the commit: " + String.join(", ", coverage.after()));
        }
        if(!coverage.routing().isEmpty()) {
            lines.add("  failFast: false among the waited steps: " + String.join(", ", coverage.routing())
                    + (commitsOverFailures
                    ? " (onFailures: commit: a record they give up on goes to the failure sinks while the positions move on)"
                    : " (a record they give up on goes to the failure sinks, and the positions are then not committed)"));
        }
        return lines;
    }

    @Override
    public String toString() {
        return NAME + "(" + store + ")";
    }

}
