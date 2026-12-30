package com.mercari.solution.config;

import com.google.common.io.CharStreams;
import com.google.gson.*;
import com.mercari.solution.module.IllegalModuleException;
import com.mercari.solution.util.TemplateUtil;
import com.mercari.solution.util.cloud.google.ArtifactRegistryUtil;
import com.mercari.solution.util.cloud.google.ParameterManagerUtil;
import com.mercari.solution.util.cloud.google.PubSubUtil;
import com.mercari.solution.util.domain.file.ResourceUtil;
import com.mercari.solution.util.domain.file.JsonUtil;
import com.mercari.solution.util.domain.file.YamlUtil;
import com.mercari.solution.util.pipeline.AssemblyEffects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Reader;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.Collectors;


public class Config implements Serializable {

    private static final Logger LOG = LoggerFactory.getLogger(Config.class);

    // meta info
    private String name;
    private String version;
    private String description;
    private String content;
    // set by parse, never read from a config: transient keeps them out of the config JSON
    private transient String launchContent;
    private transient Map<String, String> envArgs;
    private transient boolean importsReadEnvironment;
    private transient State state;
    private String resource;

    // system
    private Systems system;
    //// deprecated. use system.args
    private Map<String, String> args;
    //// deprecated. use system.imports
    private List<Import> imports;

    // pipeline config
    private Options options;
    private List<SourceConfig> sources;
    private List<TransformConfig> transforms;
    private List<SinkConfig> sinks;
    private List<ActionConfig> actions;

    private Boolean empty;

    // deprecated
    private Options settings;


    public String getName() {
        return name;
    }

    public String getDescription() {
        return description;
    }

    public Systems getSystem() {
        return system;
    }

    public List<Import> getImports() {
        return imports;
    }

    public Map<String, String> getArgs() {
        return args;
    }

    public Options getOptions() {
        return Optional
                .ofNullable(options)
                .orElse(settings);
    }

    public List<SourceConfig> getSources() {
        return sources;
    }

    public List<TransformConfig> getTransforms() {
        return transforms;
    }

    public List<SinkConfig> getSinks() {
        return sinks;
    }

    public List<ActionConfig> getActions() {
        return actions;
    }

    public List<FailureConfig> getFailureSinks() {
        return system.getFailure().getSinks();
    }

    public void setFailureSinks(final List<FailureConfig> failureSinks) {
        this.system.failure.sinks = failureSinks;
    }

    public Boolean getEmpty() {
        return empty;
    }

    public void setEmpty(Boolean empty) {
        this.empty = empty;
    }

    public String getContent() {
        return content;
    }

    /**
     * The config text to hand to another process that will run it (a launched job, the tasks of a job): the same
     * as {@link #getContent}, except that the args derived from environment variables ({@link #getEnvArgs}) keep
     * their declaration and their {@code ${args.<name>}} placeholders, for the process that runs the config to
     * resolve against its own environment. {@link #getContent} states what this process resolved them to.
     */
    // The positions of system.state are not settled either: ${state.*} and the declaration stay as written,
    // and the process that runs the config reads the store itself, so that the generation its commit is
    // conditioned on is the one of the positions it started from.
    public String getLaunchContent() {
        return launchContent != null ? launchContent : content;
    }

    /**
     * The args whose value comes from the environment of the process that loads the config
     * ({@code ${env.<NAME>}}, directly or through another arg), with their declaration as written.
     */
    public Map<String, String> getEnvArgs() {
        return envArgs != null ? envArgs : Map.of();
    }

    /**
     * {@code system.state} as this load resolved it: the range of each cursor and what the commit needs. Null
     * when the config declares none.
     */
    public State getState() {
        return state;
    }

    /** True when an arg of this config, or of a config it imports, comes from the environment. */
    public boolean readsEnvironment() {
        return !getEnvArgs().isEmpty() || importsReadEnvironment;
    }

    public void validate() {
        final List<String> errorMessages = new ArrayList<>();
        if(this.system != null) {
            errorMessages.addAll(this.system.validate());
        }
        if(this.imports != null) {
            for(int i=0; i<this.imports.size(); i++) {
                final Import imp = this.imports.get(i);
                imp.setDefaults(this.args);
                errorMessages.addAll(imp.validate(i));
            }
        }

        if(!errorMessages.isEmpty()) {
            throw new IllegalModuleException("", "pipeline", errorMessages);
        }
    }

    public void setDefaults(
            final String context,
            final Map<String, String> args) {

        if(this.system == null) {
            this.system = new Systems();
        }
        this.system.setDefaults(context, args);

        if(this.args == null) {
            this.args = new HashMap<>();
        }
        this.args.putAll(args);

        // deprecated
        if(this.imports == null) {
            this.imports = new ArrayList<>();
        } else {
            for(final Import i : this.imports) {
                i.setDefaults(this.args);
            }
        }
        if(!this.imports.isEmpty()) {
            this.system.imports = this.imports;
        }

        if(this.empty == null) {
            this.empty = false;
        }
    }

    public static class Systems implements Serializable {

        private LinkedHashMap<String, String> args;
        private String context;
        private List<Import> imports;
        private Failure failure;
        // as declared (args substituted); what a load resolved it to is Config#getState
        private StateConfig state;

        public Map<String, String> getArgs() {
            return args;
        }

        public String getContext() {
            return context;
        }

        public List<Import> getImports() {
            return imports;
        }

        public Failure getFailure() {
            return failure;
        }

        public StateConfig getState() {
            return state;
        }

        public List<String> validate() {
            final List<String> errorMessages = new ArrayList<>();
            return errorMessages;
        }

        public void setDefaults(
                final String context,
                final Map<String, String> args) {
            if(this.args == null) {
                this.args = new LinkedHashMap<>();
            }
            this.args.putAll(args);

            if(context != null && !context.isEmpty()) {
                this.context = context;
            }

            if(this.imports == null) {
                this.imports = new ArrayList<>();
            } else {
                for(final Import i : this.imports) {
                    i.setDefaults(this.args);
                }
            }

            if(this.failure == null) {
                this.failure = new Failure();
            }
            this.failure.setDefaults();
        }
    }

    public static class Failure implements Serializable {

        private Boolean failFast;
        private Boolean union;
        private List<FailureConfig> sinks;
        private String alterConfig;

        public Boolean getFailFast() {
            return failFast;
        }

        public Boolean getUnion() {
            return union;
        }

        public List<FailureConfig> getSinks() {
            return sinks;
        }

        public String getAlterConfig() {
            return alterConfig;
        }

        public List<String> validate() {
            final List<String> errorMessages = new ArrayList<>();
            return errorMessages;
        }

        public void setDefaults() {
            if(union == null) {
                union = false;
            }
            if(sinks == null) {
                sinks = new ArrayList<>();
            }
        }
    }

    public static class Import implements Serializable {

        private String base;
        private List<String> files;
        private Map<String, String> args;

        public String getBase() {
            return base;
        }

        public List<String> getFiles() {
            return files;
        }

        public Map<String, String> getArgs() {
            return args;
        }

        public List<String> validate(int index) {
            final List<String> errorMessages = new ArrayList<>();
            if((this.files == null || this.files.isEmpty()) && this.base == null) {
                errorMessages.add("config.imports[" + index + "].files must not be empty" );
            }
            return errorMessages;
        }

        public void setDefaults(final Map<String, String> args) {
            if(this.args == null) {
                this.args = new HashMap<>();
            }
            if(args != null && !args.isEmpty()) {
                this.args.putAll(args);
            }
        }
    }

    public enum Format {
        json,
        yaml,
        unknown
    }

    public static Config empty() {
        final Config config = new Config();
        config.setEmpty(true);
        return config;
    }

    public static Config load(final String configParam) throws IOException {
        return load(configParam, null, Format.unknown, new String[0]);
    }

    public static Config load(final String configParam, final String context, final Format format, final String[] args) throws IOException {
        final Map<String, String> templateArgs = extractArgs(args);
        return load(configParam, context, format, templateArgs);
    }

    public static Config load(final String configParam, final String context, final Format format, final String argsText) throws IOException {
        return load(configParam, context, format, parseArgs(argsText));
    }

    public static Config load(final String configParam, final String context, final Format format, final Map<String, String> args) throws IOException {
        return load(configParam, context, format, args, ArgsEnv.process());
    }

    /** @param env the environment {@code ${env.<NAME>}} reads in args values, instead of this process's own. */
    public static Config load(final String configParam, final String context, final Format format, final Map<String, String> args, final Map<String, String> env) throws IOException {
        return load(configParam, context, format, args, env, false, null);
    }

    /**
     * @param imported  true for a config that {@code system.imports} of another brings in
     * @param inherited the state of the config that imports this one, null when there is none
     */
    private static Config load(final String configParam, final String context, final Format format, final Map<String, String> args, final Map<String, String> env, final boolean imported, final State inherited) throws IOException {
        final String content = readContent(configParam);
        if(content == null) {
            // a subscription config resource with no message available yields an empty pipeline
            return empty();
        }
        return parse(content, context, format, args, env, imported, inherited);
    }

    /**
     * Resolves the config parameter to its raw text content without parsing, accepting the same
     * forms as {@link #load} (GCS, Parameter Manager, Artifact Registry, base64, Pub/Sub
     * subscription, local file path, or the config body itself). Returns null only for a
     * subscription resource with no message available.
     */
    public static String readContent(final String configParam) throws IOException {
        if(configParam == null) {
            throw new IllegalModuleException("", "pipeline", List.of("pipeline parameter config must not be null"));
        }

        final String content;
        if(ResourceUtil.isStorageUri(configParam)) {
            LOG.info("config parameter is storage path: {}", configParam);
            content = ResourceUtil.readString(configParam);
        } else if(ParameterManagerUtil.isParameterVersionResource(configParam)) {
            LOG.info("config parameter is Parameter Manager resource: {}", configParam);
            final ParameterManagerUtil.Version version = ParameterManagerUtil.getParameterVersion(configParam);
            content = new String(version.payload, StandardCharsets.UTF_8);
        } else if(configParam.startsWith("ar://")) {
            LOG.info("config parameter is GAR path: {}", configParam);
            final byte[] bytes = ArtifactRegistryUtil.download(configParam);
            content = new String(bytes, StandardCharsets.UTF_8);
        } else if(configParam.startsWith("data:")) {
            LOG.info("config parameter is base64 encoded");
            content = new String(Base64.getDecoder().decode(configParam.replaceFirst("data:", "")), StandardCharsets.UTF_8);
        } else if(PubSubUtil.isSubscriptionResource(configParam)) {
            LOG.info("config parameter is PubSub Subscription: {}", configParam);
            AssemblyEffects.require("loading the config takes a message off the subscription " + configParam);
            content = PubSubUtil.getTextMessage(configParam);
            if(content == null) {
                return null;
            }
            LOG.info("config content: {}", content);
        } else  {
            Path path;
            try {
                path = Paths.get(configParam);
            } catch (final Throwable e) {
                path = null;
            }
            if(path != null && Files.exists(path) && !Files.isDirectory(path)) {
                LOG.info("config parameter is local file path: {}", configParam);
                content = Files.readString(path, StandardCharsets.UTF_8);
            } else {
                LOG.info("config parameter body: {}", configParam);
                content = configParam;
            }
        }

        if(content == null) {
            throw new IllegalModuleException("", "pipeline", List.of("pipeline parameter config must not be empty"));
        }

        return content;
    }

    /** Whether {@link #readContent} takes the text for the place of a config, and not for the config itself. */
    public static boolean isReference(final String configParam) {
        if(ResourceUtil.isStorageUri(configParam)
                || ParameterManagerUtil.isParameterVersionResource(configParam)
                || configParam.startsWith("ar://")
                || configParam.startsWith("data:")
                || PubSubUtil.isSubscriptionResource(configParam)) {
            return true;
        }
        try {
            final Path path = Paths.get(configParam);
            return Files.exists(path) && !Files.isDirectory(path);
        } catch (final Throwable e) {
            return false;
        }
    }

    public static Config parse(final String configText, final String context, final Format format, final String[] args) {
        final Map<String, String> templateArgs = extractArgs(args);
        return parse(configText, context, format, templateArgs);
    }

    public static Config parse(final String configText, final String context, final Format format, final Map<String, String> templateArgs) {
        return parse(configText, context, format, templateArgs, ArgsEnv.process());
    }

    /** @param env the environment {@code ${env.<NAME>}} reads in args values, instead of this process's own. */
    public static Config parse(final String configText, final String context, final Format format, final Map<String, String> templateArgs, final Map<String, String> env) {
        return parse(configText, context, format, templateArgs, env, false, null);
    }

    private static Config parse(final String configText, final String context, final Format format, final Map<String, String> templateArgs, final Map<String, String> env, final boolean imported, final State inherited) {
        try {
            JsonObject jsonObject = convertConfigJson(configText, format);

            // the modules' runtime template arguments: config defaults (args / system.args) overridden by the
            // load-time args — the same values that substitute ${args.*} over the config text
            final Map<String, String> moduleArgs;
            final Map<String, String> envArgs;
            final String launchContent;
            final State state;
            try {
                final JsonObject declared = jsonObject;
                State.checkArgs(declared, templateArgs, inherited != null);
                // An imported config is loaded again by the process that runs the launched config: what its
                // args read from storage would not be the values this load froze, so they do not read it.
                final ResolvedArgs resolved = resolveArgs(declared, templateArgs, env,
                        imported ? ArgsStorage.refusedInImport() : new ArgsStorage());
                moduleArgs = resolved.values();
                envArgs = resolved.envArgs();
                jsonObject = substituteArgs(declared, moduleArgs); // evaluated once: templated args (dates, uuids) stay consistent
                writeResolvedArgs(jsonObject, moduleArgs);
                final String envLaunchContent = envArgs.isEmpty() ? null : launchContent(declared, moduleArgs, envArgs.keySet());
                // After the args, so that the store path and the next positions can use them. The positions are
                // read once, here, and substituted as literals; the content handed to another process keeps the
                // placeholders, for that process to read the store itself (see getLaunchContent).
                state = State.load(jsonObject, env, imported);
                if(state != null) {
                    launchContent = envLaunchContent != null ? envLaunchContent : jsonObject.toString();
                    jsonObject = state.substitute(jsonObject);
                } else {
                    launchContent = envLaunchContent;
                    if(inherited != null) {
                        // the modules of an imported config take the ranges of the config that imports it
                        jsonObject = inherited.substitute(jsonObject);
                    }
                }
            } catch (Throwable e) {
                throw new IllegalModuleException("", "pipeline", e);
            }

            LOG.info("Pipeline config: \n{}", new GsonBuilder().setPrettyPrinting().serializeNulls().create().toJson(jsonObject));

            final Config config = JsonUtil.fromJson(jsonObject, Config.class);
            if(config == null) {
                throw new IllegalModuleException("", "pipeline", List.of("config must not be empty"));
            }
            config.validate();
            config.setDefaults(context, moduleArgs);

            final List<FailureConfig> failureSinks = Optional.ofNullable(config.getSystem().getFailure().getSinks()).orElseGet(ArrayList::new)
                    .stream()
                    .filter(Objects::nonNull)
                    .peek(c -> c.setArgs(moduleArgs))
                    .peek(c -> c.applyContext(config.system.context))
                    .collect(Collectors.toList());

            final List<SourceConfig> sources = Optional.ofNullable(config.getSources()).orElseGet(ArrayList::new)
                    .stream()
                    .filter(Objects::nonNull)
                    .peek(c -> c.setArgs(moduleArgs))
                    .peek(c -> c.applyContext(config.system.context))
                    .peek(c -> c.setFailFast(config.system.failure.failFast))
                    .peek(c -> c.addFailureSinks(failureSinks))
                    .collect(Collectors.toList());
            final List<TransformConfig> transforms = Optional.ofNullable(config.getTransforms()).orElseGet(ArrayList::new)
                    .stream()
                    .filter(Objects::nonNull)
                    .peek(c -> c.setArgs(moduleArgs))
                    .peek(c -> c.applyContext(config.system.context))
                    .peek(c -> c.setFailFast(config.system.failure.failFast))
                    .peek(c -> c.addFailureSinks(failureSinks))
                    .collect(Collectors.toList());
            final List<SinkConfig> sinks = Optional.ofNullable(config.getSinks()).orElseGet(ArrayList::new)
                    .stream()
                    .filter(Objects::nonNull)
                    .peek(c -> c.setArgs(moduleArgs))
                    .peek(c -> c.applyContext(config.system.context))
                    .peek(c -> c.setFailFast(config.system.failure.failFast))
                    .peek(c -> c.addFailureSinks(failureSinks))
                    .collect(Collectors.toList());
            final List<ActionConfig> actions = Optional.ofNullable(config.getActions()).orElseGet(ArrayList::new)
                    .stream()
                    .filter(Objects::nonNull)
                    .peek(c -> c.setArgs(moduleArgs))
                    .peek(c -> c.applyContext(config.system.context))
                    .peek(c -> c.setFailFast(config.system.failure.failFast))
                    .peek(c -> c.addFailureSinks(failureSinks))
                    .collect(Collectors.toList());

            for(final Import i : config.getSystem().getImports()) {
                for(final String path : i.getFiles()) {
                    final String configPath = (i.getBase() == null ? "" : i.getBase()) + path;
                    final Config importConfig = load(configPath, config.system.context, format, i.args, env, true,
                            state != null ? state : inherited);
                    config.importsReadEnvironment = config.importsReadEnvironment || importConfig.readsEnvironment();
                    if(importConfig.getSources() != null) {
                        sources.addAll(importConfig.getSources()
                                .stream()
                                .peek(c -> c.setArgs(i.args))
                                .peek(c -> c.applyContext(config.system.context))
                                .peek(c -> c.setFailFast(config.system.failure.failFast))
                                .peek(c -> c.addFailureSinks(failureSinks))
                                .toList());
                    }
                    if(importConfig.getTransforms() != null) {
                        transforms.addAll(importConfig.getTransforms()
                                .stream()
                                .peek(c -> c.setArgs(i.args))
                                .peek(c -> c.applyContext(config.system.context))
                                .peek(c -> c.setFailFast(config.system.failure.failFast))
                                .peek(c -> c.addFailureSinks(failureSinks))
                                .toList());
                    }
                    if(importConfig.getSinks() != null) {
                        sinks.addAll(importConfig.getSinks()
                                .stream()
                                .peek(c -> c.setArgs(i.args))
                                .peek(c -> c.applyContext(config.system.context))
                                .peek(c -> c.setFailFast(config.system.failure.failFast))
                                .peek(c -> c.addFailureSinks(failureSinks))
                                .toList());
                    }
                    if(importConfig.getActions() != null) {
                        actions.addAll(importConfig.getActions()
                                .stream()
                                .peek(c -> c.setArgs(i.args))
                                .peek(c -> c.applyContext(config.system.context))
                                .peek(c -> c.setFailFast(config.system.failure.failFast))
                                .peek(c -> c.addFailureSinks(failureSinks))
                                .toList());
                    }
                }
            }

            if(sources.isEmpty() && transforms.isEmpty() && sinks.isEmpty() && actions.isEmpty()) {
                throw new IllegalModuleException("", "pipeline", List.of("config has no module(sources,transforms,sinks,actions) definition"));
            }

            config.sources = sources;
            config.transforms = transforms;
            config.sinks = sinks;
            config.actions = actions;
            config.setFailureSinks(failureSinks);

            config.content = jsonObject.toString();
            config.launchContent = launchContent;
            config.envArgs = envArgs;
            config.state = state;

            return config;
        } catch (Throwable e) {
            throw new IllegalModuleException("", "pipeline", e);
        }
    }

    public static JsonObject convertConfigJson(
            final Reader reader,
            final Format format) {
        try {
            final String configText = CharStreams.toString(reader);
            return convertConfigJson(configText, format);
        } catch (IOException e) {
            throw new IllegalModuleException("", "pipeline", e);
        }
    }

    public static JsonObject convertConfigJson(
            final String configText,
            final Format format) {

        // the config text itself is kept out of these messages: they reach logs and API / HTTP error responses,
        // and a config can hold credentials written inline (a JDBC password, static cloud keys)
        switch (format) {
            case yaml -> {
                try {
                    return parseYaml(configText);
                } catch (final Throwable e) {
                    final String errorMessage = "Failed to parse config yaml error: " + e.getMessage();
                    LOG.error(errorMessage);
                    throw new IllegalModuleException("", "pipeline", List.of(errorMessage));
                }
            }
            case json -> {
                try {
                    return JsonUtil.fromJson(configText, JsonObject.class);
                } catch (final Throwable e) {
                    final String errorMessage = "Failed to parse config json error: " + e.getMessage();
                    LOG.error(errorMessage);
                    throw new IllegalModuleException("", "pipeline", List.of(errorMessage));
                }
            }
            default -> {
                try {
                    return JsonUtil.fromJson(configText, JsonObject.class);
                } catch (final JsonSyntaxException e) {
                    try {
                        return parseYaml(configText);
                    } catch (final Throwable ee) {
                        final String errorMessage = "Failed to parse config (neither json nor yaml)";
                        LOG.error(errorMessage);
                        // not json: report the yaml error (e.g. duplicate key), not the json syntax error
                        throw new IllegalModuleException(errorMessage, ee);
                    }
                } catch (final Throwable e) {
                    final String errorMessage = "Failed to parse config json";
                    LOG.error(errorMessage);
                    throw new IllegalModuleException(errorMessage, e);
                }
            }
        }
    }

    /**
     * The characters an arg supplied as data by a caller (a serve-mode request arg, a procedure parameter read
     * from the environment) must not hold. Such a value overrides or becomes an arg, and args are pasted as text
     * into the config and into later templated args before FreeMarker evaluates them, with the {@code utils}
     * functions (access tokens, secrets, outbound HTTP). Refusing only complete template syntax is not enough,
     * as pasted values combine with the text around them:
     * <ul>
     *   <li>{@code $ # { }}: two adjacent placeholders ({@code ${args.a}${args.b}} given {@code $} and {@code {...}})
     *   would form an interpolation;</li>
     *   <li>{@code <}: a directive ({@code <#...>});</li>
     *   <li>{@code ' " \}: a placeholder inside a string literal of a template expression
     *   ({@code ${f('${args.a}')}}) would let the value close the literal and write an expression of its own.</li>
     * </ul>
     */
    public static final String NON_PLAIN_ARG_CHARACTERS = "$#{}<'\"\\";

    /** True when the text holds none of {@link #NON_PLAIN_ARG_CHARACTERS} (null included). */
    public static boolean isPlainArgText(final String text) {
        if(text == null) {
            return true;
        }
        for(int i = 0; i < text.length(); i++) {
            if(NON_PLAIN_ARG_CHARACTERS.indexOf(text.charAt(i)) >= 0) {
                return false;
            }
        }
        return true;
    }

    static Map<String, String> extractArgs(final String[] args) {
        final Map<String, Map<String, String>> argsParameters = filterConfigArgs(args);
        return new LinkedHashMap<>(argsParameters.getOrDefault("args", new LinkedHashMap<>()));
    }

    // anything written as ${args.<...>}: only exact names are ever substituted, so every other spelling stays literal
    private static final Pattern UNRESOLVED_ARG = Pattern.compile("\\$\\{args\\.([^}]+)\\}");

    /**
     * Names of {@code ${args.<name>}} placeholders still present in a config text after substitution:
     * arguments neither defined in the config's {@code args} / {@code system.args} nor passed at load time.
     */
    public static List<String> unresolvedArgs(final String content) {
        final List<String> names = new ArrayList<>();
        if(content == null) return names;
        final java.util.regex.Matcher m = UNRESOLVED_ARG.matcher(content);
        while(m.find()) {
            if(!names.contains(m.group(1))) names.add(m.group(1));
        }
        return names;
    }

    private static Map<String, String> parseArgs(String argsText) {
        if(argsText == null || argsText.isEmpty()) {
            return new HashMap<>();
        }
        try {
            return templateArgs(JsonUtil.fromJson(argsText, JsonObject.class));
        } catch (final Throwable t) {
            throw new IllegalArgumentException("Failed to parse pipeline args: " + argsText, t);
        }
    }

    /**
     * JSON args as template args: string values as-is (their JSON quotes would break the config text), other
     * values as their JSON text, nulls skipped — the convention shared by every args entry point.
     */
    public static Map<String, String> templateArgs(final JsonObject args) {
        final Map<String, String> parsed = new HashMap<>();
        if(args == null) {
            return parsed;
        }
        for(final Map.Entry<String, JsonElement> entry : args.entrySet()) {
            final JsonElement value = entry.getValue();
            if(value == null || value.isJsonNull()) {
                continue;
            }
            parsed.put(entry.getKey(), value.isJsonPrimitive() && value.getAsJsonPrimitive().isString()
                    ? value.getAsString() : value.toString());
        }
        return parsed;
    }

    /** Substitutes {@code ${args.*}} from {@code args} / {@code system.args} (+ extra params) over the whole config text. */
    public static JsonObject processArgs(final JsonObject configJson, final Map<String, String> paramsArgs) {
        return substituteArgs(configJson, resolveArgs(configJson, paramsArgs));
    }

    /** Substitutes {@code ${args.<name>}} over the config text with already-resolved values. */
    public static JsonObject substituteArgs(final JsonObject configJson, final Map<String, String> resolved) {
        if(resolved.isEmpty()) {
            return configJson;
        }
        String configText = configJson.toString();
        for(final Map.Entry<String, String> entry : resolved.entrySet()) {
            // the placeholder sits inside JSON text: escape the value as JSON string content (quotes, backslashes,
            // control characters) and neutralise regex replacement metacharacters ($, backslash)
            final String json = new Gson().toJson(entry.getValue());
            final String escaped = json.substring(1, json.length() - 1);
            configText = configText.replaceAll(Pattern.quote("${args." + entry.getKey() + "}"), java.util.regex.Matcher.quoteReplacement(escaped));
        }
        return JsonUtil.fromJson(configText, JsonObject.class);
    }

    /**
     * Writes the effective template arguments back into the config's args blocks, so that the config text kept
     * with a job ({@link #getContent}) states the values it ran with rather than the defaults they overrode:
     * a name declared under {@code args} / {@code system.args} is updated where it is declared, one passed at
     * load time only is added to {@code system.args}.
     */
    static void writeResolvedArgs(final JsonObject configJson, final Map<String, String> resolved) {
        if(resolved.isEmpty()) {
            return;
        }
        if(configJson.has("system") && !configJson.get("system").isJsonObject()) {
            return; // not a config this can describe: validation reports it
        }
        final JsonObject topArgs = configJson.has("args") && configJson.get("args").isJsonObject()
                ? configJson.getAsJsonObject("args") : null;
        JsonObject systemArgs = configJson.has("system") && configJson.getAsJsonObject("system").has("args")
                && configJson.getAsJsonObject("system").get("args").isJsonObject()
                ? configJson.getAsJsonObject("system").getAsJsonObject("args") : null;
        for(final Map.Entry<String, String> entry : resolved.entrySet()) {
            if(TemplateUtil.isTemplateText(entry.getValue())) {
                // a value that still reads as a template (an escaped ${...}) would be evaluated a second time by
                // whoever loads this content: its declaration is left as it was written
                continue;
            }
            final boolean inTop = topArgs != null && topArgs.has(entry.getKey());
            if(inTop) {
                topArgs.addProperty(entry.getKey(), entry.getValue());
            }
            if(systemArgs != null && systemArgs.has(entry.getKey())) {
                systemArgs.addProperty(entry.getKey(), entry.getValue());
            } else if(!inTop) {
                if(systemArgs == null) {
                    if(!configJson.has("system")) {
                        configJson.add("system", new JsonObject());
                    }
                    if(configJson.getAsJsonObject("system").has("args")) {
                        return; // system.args is not an object: validation reports it
                    }
                    systemArgs = new JsonObject();
                    configJson.getAsJsonObject("system").add("args", systemArgs);
                }
                systemArgs.addProperty(entry.getKey(), entry.getValue());
            }
        }
    }

    /**
     * The effective template arguments of a config: {@code args} / {@code system.args} defaults (with their own
     * templates evaluated, earlier entries usable by later ones) overridden by the load-time {@code paramsArgs}.
     * These substitute {@code ${args.<name>}} over the config text and are the modules' runtime template
     * arguments ({@code ${<name>}} inside module templates such as a BigQuery query).
     */
    public static Map<String, String> resolveArgs(final JsonObject configJson, final Map<String, String> paramsArgs) {
        return resolveArgs(configJson, paramsArgs, ArgsEnv.process()).values();
    }

    /**
     * The outcome of resolving a config's args.
     *
     * @param values the effective template arguments
     * @param envArgs those whose value comes from the environment — a template that read {@code ${env.<NAME>}}
     *                (set or not), or one that refers to such an arg — with their declaration as written
     */
    record ResolvedArgs(Map<String, String> values, Map<String, String> envArgs) {}

    /**
     * {@link #resolveArgs(JsonObject, Map)} against the given environment: a templated value may read the
     * variables {@link ArgsEnv} allows as {@code ${env.<NAME>}}, so that processes sharing a config and args
     * (the tasks of a job) resolve it differently.
     * <p>
     * A templated value may also read a Cloud Storage object ({@code utils.storage}, {@link ArgsStorage}): like
     * {@code env}, it is offered to args values only.
     */
    static ResolvedArgs resolveArgs(final JsonObject configJson, final Map<String, String> paramsArgs, final Map<String, String> env) {
        return resolveArgs(configJson, paramsArgs, env, new ArgsStorage());
    }

    /** @param storage what {@code utils.storage} is in the args values: one for the whole load */
    private static ResolvedArgs resolveArgs(final JsonObject configJson, final Map<String, String> paramsArgs, final Map<String, String> env, final ArgsStorage storage) {
        final Map<String, String> args = declaredArgs(configJson);

        if(paramsArgs != null && !paramsArgs.isEmpty()) {
            args.putAll(paramsArgs);
        }

        final Map<String, String> resolved = new LinkedHashMap<>();
        final Map<String, String> envArgs = new LinkedHashMap<>();
        if(args.isEmpty()) {
            return new ResolvedArgs(resolved, envArgs);
        }

        // one for the whole load: each object is read once, whichever args ask for it
        final Map<String, Object> utils = TemplateUtil.utilsWith("storage", storage);
        final Map<String,String> values = new LinkedHashMap<>();
        for(final Map.Entry<String,String> entry : args.entrySet()) {
            final String value;
            if(TemplateUtil.isTemplateText(entry.getValue())) {
                String entryValue = entry.getValue();
                boolean fromEnv = false;
                for(final Map.Entry<String, String> ventry : values.entrySet()) {
                    if(!fromEnv && entryValue.contains(ventry.getKey())) {
                        final String name = ventry.getKey().substring("${args.".length(), ventry.getKey().length() - 1);
                        fromEnv = envArgs.containsKey(name);
                    }
                    entryValue = entryValue.replaceAll(Pattern.quote(ventry.getKey()), java.util.regex.Matcher.quoteReplacement(ventry.getValue()));
                }
                final ArgsEnv.Model envModel = new ArgsEnv.Model(env);
                final Map<String, Object> data = new LinkedHashMap<>(values);
                data.put("env", envModel);
                data.put("utils", utils);
                try {
                    value = TemplateUtil.executeStrictTemplate(entryValue, data);
                } catch (final RuntimeException e) {
                    for(Throwable cause = e.getCause(); cause != null; cause = cause.getCause()) {
                        if(cause instanceof ArgsStorage.ReadException read) {
                            // the template engine names the function that failed, not why
                            throw new IllegalArgumentException("args." + entry.getKey() + ": " + read.getMessage(), read);
                        }
                    }
                    final List<String> unset = e.getCause() instanceof freemarker.core.InvalidReferenceException reference
                            ? blamedEnvReads(reference.getBlamedExpressionString(), envModel.missing())
                            : List.of();
                    if(unset.isEmpty()) {
                        throw e;
                    }
                    throw new IllegalArgumentException("args." + entry.getKey() + " reads environment variable "
                            + String.join(", ", unset) + ", which is not set in this process. Give it a default"
                            + " for where it is not set (a local run, a validation), e.g. ${env."
                            + unset.getFirst() + "!'0'}", e);
                }
                if(fromEnv || envModel.wasRead()) {
                    envArgs.put(entry.getKey(), entry.getValue());
                }
            } else {
                value = entry.getValue();
            }
            values.put("${args." + entry.getKey() + "}", value);
            resolved.put(entry.getKey(), value);
        }
        return new ResolvedArgs(resolved, envArgs);
    }

    /**
     * The unset environment variables an undefined-reference failure is about: those the expression the template
     * engine blames reads. An unset variable read with a default is among {@code missing} too and is not what
     * failed, so a failure elsewhere in the same value (an undeclared arg) keeps its own message.
     */
    private static List<String> blamedEnvReads(final String blamedExpression, final Set<String> missing) {
        if(blamedExpression == null) {
            // nothing to tell them apart by
            return List.copyOf(missing);
        }
        final List<String> blamed = new ArrayList<>();
        for(final String name : missing) {
            // the name as a whole: MPIPELINE_ENV_A is not read by env.MPIPELINE_ENV_AB
            if(Pattern.compile("(?<![A-Za-z0-9_])" + Pattern.quote(name) + "(?![A-Za-z0-9_])").matcher(blamedExpression).find()) {
                blamed.add(name);
            }
        }
        return blamed;
    }

    /**
     * The config text for another process to run (see {@link #getLaunchContent}): the args this process can
     * settle are substituted and written back as in the content, while the env-derived ones keep their
     * declaration and placeholders. A fixed arg an env-derived declaration refers to is substituted into it, so
     * a value computed once here (a date, a uuid) is the same in every process that resolves the rest.
     */
    static String launchContent(final JsonObject declared, final Map<String, String> resolved, final Set<String> envArgNames) {
        final Map<String, String> fixed = new LinkedHashMap<>(resolved);
        fixed.keySet().removeAll(envArgNames);
        final JsonObject launchJson = substituteArgs(declared.deepCopy(), fixed);
        writeResolvedArgs(launchJson, fixed);
        return launchJson.toString();
    }

    /**
     * The template arguments a config declares ({@code system.args} merged with the deprecated top-level
     * {@code args}, top-level entries overriding), as written: nothing is evaluated. For showing or checking the
     * args of a config the server did not author (e.g. one read back from a job), where evaluating its templates
     * would run someone else's template text with the server's identity.
     */
    public static Map<String, String> declaredArgs(final JsonObject configJson) {
        // system.args and the (deprecated) top-level args are merged, top-level entries overriding
        final JsonObject argsJsonObject = new JsonObject();
        if(configJson.has("system") && configJson.get("system").isJsonObject()
                && configJson.getAsJsonObject("system").has("args")
                && configJson.getAsJsonObject("system").get("args").isJsonObject()) {
            for(final Map.Entry<String, JsonElement> e : configJson.getAsJsonObject("system").getAsJsonObject("args").entrySet()) {
                argsJsonObject.add(e.getKey(), e.getValue());
            }
        }
        if(configJson.has("args") && configJson.get("args").isJsonObject()) {
            for(final Map.Entry<String, JsonElement> e : configJson.getAsJsonObject("args").entrySet()) {
                argsJsonObject.add(e.getKey(), e.getValue());
            }
        }

        final Map<String, String> args = new LinkedHashMap<>();
        for(final Map.Entry<String, JsonElement> entry : argsJsonObject.entrySet()) {
            if(entry.getValue().isJsonPrimitive()) {
                final JsonPrimitive primitive = entry.getValue().getAsJsonPrimitive();
                if(primitive.isString()) {
                    args.put(entry.getKey(), entry.getValue().getAsString());
                } else {
                    args.put(entry.getKey(), entry.getValue().toString());
                }
            } else {
                args.put(entry.getKey(), entry.getValue().toString());
            }
        }
        return args;
    }

    private static Map<String, Map<String, String>> filterConfigArgs(final String[] args) {
        return Arrays.stream(args)
                .filter(s -> s.contains("=") && s.split("=")[0].contains("."))
                .map(s -> s.startsWith("--") ? s.replaceFirst("--", "") : s)
                .collect(Collectors.groupingBy(
                        s -> s.substring(0, s.indexOf(".")),
                        Collectors.toMap(
                                s -> s.substring(s.indexOf(".") + 1).split("=")[0],
                                s -> s.substring(s.indexOf(".") + 1).split("=", 2)[1],
                                (s1, s2) -> s2)));
    }

    private static JsonObject parseYaml(final String text) {
        final JsonElement element = YamlUtil.toJson(text);
        if (!element.isJsonObject()) {
            throw new IllegalArgumentException("config yaml root must be a mapping, but was: " + element);
        }
        return element.getAsJsonObject();
    }

}
