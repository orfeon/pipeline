package com.mercari.solution.module.action;

import com.mercari.solution.module.Action;
import com.mercari.solution.module.Schema;
import com.mercari.solution.module.Action.Trigger;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.mercari.solution.module.IllegalModuleException;
import com.mercari.solution.module.MElement;
import com.mercari.solution.util.TemplateUtil;
import com.mercari.solution.util.cloud.VersionedObjectStore;
import com.mercari.solution.util.schema.converter.MapToJsonConverter;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.util.MimeTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Action service that writes a small file from the triggering elements — the control-plane
 * counterpart of the storage sink. The storage sink writes datasets; this action writes
 * execution artifacts: result histories (e.g. the file list a storage sink emitted),
 * summary reports, or marker files (e.g. an empty {@code _SUCCESS} object with trigger: once).
 *
 * Content: with {@code content} set, the rendered template becomes the file body
 * (perElement: the element's fields, collect: {@code elements}/{@code size}); without it,
 * the elements are written as JSON Lines (one JSON object per element — empty file for once).
 *
 * Note: each execution creates/overwrites the object at {@code output}. With perElement,
 * include element fields in the output template so executions do not overwrite each other.
 * Writes are not idempotent-safe beyond being full overwrites: a retried bundle rewrites the
 * same content.
 *
 * Conditional write: with {@code ifGenerationMatch} the object is written only while it is at
 * that generation ({@code 0}: only while it does not exist), so a value read when the config
 * was loaded ({@code utils.storage.generation} in args) is replaced only if no other run wrote
 * in between (docs/design/incremental-state.md §4.4). An object that already holds exactly the
 * content to write counts as written: that is what the retry of a firing whose write went
 * through finds.
 */
@Action.Service(name = "storage")
public class StorageAction implements ActionService {

    private static final Logger LOG = LoggerFactory.getLogger(StorageAction.class);

    public static class Parameters implements Serializable {

        public String output;
        public String content;
        /** A generation (template-able), {@code 0} for "the object must not exist". Cloud Storage only. */
        public String ifGenerationMatch;

        public List<String> validate(final String name) {
            final List<String> errorMessages = new ArrayList<>();
            if(this.output == null) {
                errorMessages.add("action module[" + name + "].parameters.output must not be null");
            }
            if(this.ifGenerationMatch != null) {
                // what can be told before the templates are rendered
                if(this.output != null && !TemplateUtil.isTemplateText(this.output)) {
                    if(!VersionedObjectStore.supports(this.output)) {
                        errorMessages.add("action module[" + name + "].parameters.ifGenerationMatch is supported for"
                                + " Cloud Storage only (gs://bucket/object), not for output: " + this.output);
                    } else if(!VersionedObjectStore.namesObject(this.output)) {
                        // told here, not when the action fires: by then every sink has written
                        errorMessages.add("action module[" + name + "].parameters.output must name an object"
                                + " (gs://bucket/object): " + this.output);
                    }
                }
                if(!TemplateUtil.isTemplateText(this.ifGenerationMatch) && parseGeneration(this.ifGenerationMatch) == null) {
                    errorMessages.add("action module[" + name + "].parameters.ifGenerationMatch must be a generation"
                            + " (a non-negative integer, 0 for an object that must not exist): " + this.ifGenerationMatch);
                }
            }
            return errorMessages;
        }

    }

    private String name;
    private Trigger trigger;
    private Parameters parameters;


    @Override
    public void configure(final String name, final Trigger trigger, final String operation, final JsonObject parametersJson, final PipelineOptions options, final Schema inputSchema) {
        this.name = name;
        this.trigger = trigger;
        this.parameters = new Gson().fromJson(parametersJson, Parameters.class);
        if(this.parameters == null) {
            throw new IllegalModuleException("action module[" + name + "].parameters must not be empty");
        }
        final List<String> errorMessages = this.parameters.validate(name);
        if(!errorMessages.isEmpty()) {
            throw new IllegalModuleException(errorMessages);
        }
    }

    @Override
    public void setup() {

    }

    @Override
    public ActionResult execute(final List<MElement> elements) throws Exception {
        final Map<String, Object> data = switch (trigger) {
            case perElement -> elements.getFirst().asPrimitiveMap();
            case once, collect -> Action.createCollectTemplateData(elements);
        };
        final String path = template(parameters.output, data);
        final String body = createBody(data);
        final byte[] bytes = body.getBytes(StandardCharsets.UTF_8);

        if(parameters.ifGenerationMatch != null) {
            return writeIfGenerationMatch(path, bytes, template(parameters.ifGenerationMatch, data), elements.size());
        }

        final ResourceId resource = FileSystems.matchNewResource(path, false);
        try(final WritableByteChannel channel = FileSystems.create(resource, MimeTypes.TEXT)) {
            channel.write(ByteBuffer.wrap(bytes));
        }
        LOG.info("action module[{}] wrote {} bytes to: {}", name, bytes.length, path);
        return ActionResult.of("write", path, "DONE", "bytes: " + bytes.length + ", elements: " + elements.size());
    }

    private ActionResult writeIfGenerationMatch(
            final String path,
            final byte[] bytes,
            final String generationText,
            final int elements) throws IOException {

        final Long expected = parseGeneration(generationText);
        if(expected == null) {
            throw new NonRetryableException("action module[" + name + "].parameters.ifGenerationMatch must be a"
                    + " generation (a non-negative integer, 0 for an object that must not exist): " + generationText);
        }
        if(!VersionedObjectStore.supports(path)) {
            throw new NonRetryableException("action module[" + name + "].parameters.ifGenerationMatch is supported"
                    + " for Cloud Storage only (gs://bucket/object), not for output: " + path);
        }
        if(!VersionedObjectStore.namesObject(path)) {
            throw new NonRetryableException("action module[" + name + "].parameters.output must name an object"
                    + " (gs://bucket/object): " + path);
        }
        final VersionedObjectStore store = VersionedObjectStore.of(path);
        try {
            final long generation = store.write(path, bytes, MimeTypes.TEXT, expected);
            LOG.info("action module[{}] wrote {} bytes to: {} (generation {} -> {})", name, bytes.length, path, expected, generation);
            return ActionResult.of("write", path, "DONE",
                    "bytes: " + bytes.length + ", elements: " + elements + ", generation: " + generation);
        } catch (final VersionedObjectStore.PreconditionFailedException e) {
            // Not at the expected generation. If the object holds exactly what this firing writes, the write
            // already happened: an earlier attempt of this firing whose answer was lost (a retried request, a
            // retried bundle), or a run that committed the same value. Otherwise another writer got there first.
            final VersionedObjectStore.Snapshot current = store.read(path, bytes.length);
            if(current.exists() && current.bytes() != null && Arrays.equals(current.bytes(), bytes)) {
                LOG.info("action module[{}] found {} already holding the content to write (generation {}): nothing written",
                        name, path, current.generation());
                return ActionResult.of("write", path, "DONE",
                        "bytes: " + bytes.length + ", elements: " + elements + ", generation: " + current.generation()
                                + ", already written");
            }
            throw new NonRetryableException("action module[" + name + "] did not write " + path + ": it is expected at"
                    + " generation " + expected + " (ifGenerationMatch) and is at "
                    + (current.exists() ? "generation " + current.generation() : "no generation: it does not exist")
                    + ". Another writer changed it after that generation was read");
        }
    }

    /** A generation out of its text, null when it is not one. */
    static Long parseGeneration(final String text) {
        if(text == null) {
            return null;
        }
        try {
            final long generation = Long.parseLong(text.strip());
            return generation < 0 ? null : generation;
        } catch (final NumberFormatException e) {
            return null;
        }
    }

    private String createBody(final Map<String, Object> data) {
        if(parameters.content != null) {
            return template(parameters.content, data);
        }
        // default body: JSON Lines of the elements' fields (empty for trigger: once)
        final StringBuilder sb = new StringBuilder();
        if(data.get("elements") instanceof List<?> elements) {
            for(final Object element : elements) {
                if(element instanceof Map<?, ?> map) {
                    @SuppressWarnings("unchecked")
                    final Map<String, Object> values = (Map<String, Object>) map;
                    sb.append(MapToJsonConverter.convertObject(values)).append("\n");
                }
            }
        } else {
            sb.append(MapToJsonConverter.convertObject(data)).append("\n");
        }
        return sb.toString();
    }

    private static String template(final String text, final Map<String, Object> data) {
        return TemplateUtil.executeStrictTemplateIfNeeded(text, data);
    }

}
