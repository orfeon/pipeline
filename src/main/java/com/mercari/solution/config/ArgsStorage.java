package com.mercari.solution.config;

import com.mercari.solution.util.cloud.VersionedObjectStore;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * {@code utils.storage} inside an {@code args} value: reads a small Cloud Storage object when the config is
 * loaded, so that a value one run left behind (the position it processed up to) is a literal in the next
 * run's config (docs/design/incremental-state.md §4.2).
 *
 * <pre>
 * from:           "${utils.storage.read('gs://bucket/state/events.txt', '2026-01-01T00:00:00Z')}"
 * fromGeneration: "${utils.storage.generation('gs://bucket/state/events.txt')}"
 * </pre>
 *
 * It exists in args values only, as {@code env} does: an arg is evaluated once, by the process that loads the
 * config, and what it resolved to is what every module and every worker sees. A read inside a module's
 * per-record template would run per record, at different times.
 * <p>
 * One instance serves one config load and reads each object once: the content {@link #read} returns and the
 * generation {@link #generation} returns are those of the same read, whichever is asked first. That is what
 * lets a later write be conditioned on "the object is still what this run read" (the storage action's
 * {@code ifGenerationMatch}).
 * <p>
 * The content is spliced into the config text, and whoever can write the object is not always who wrote the
 * config. So it is held to the rule of the other values a config does not author (the request args of serve
 * mode, the parameters of a stored procedure): a plain value, {@link Config#isPlainArgText}.
 */
public final class ArgsStorage {

    /** An object read into an arg is a value, not a document. */
    static final int MAX_BYTES = 4096;

    /**
     * Why a read was refused or failed. The template engine reports a failing function by its name only, so
     * the loader looks for this in the causes to say what happened ({@link Config}).
     */
    public static final class ReadException extends IllegalArgumentException {

        ReadException(final String message) {
            super(message);
        }

        ReadException(final String message, final Throwable cause) {
            super(message, cause);
        }

    }

    private final Map<String, VersionedObjectStore.Snapshot> snapshots = new LinkedHashMap<>();

    /** Why this instance reads nothing, null when it reads. */
    private final String refusal;

    public ArgsStorage() {
        this.refusal = null;
    }

    private ArgsStorage(final String refusal) {
        this.refusal = refusal;
    }

    /**
     * For the args of a config that {@code system.imports} brings in: every use is an error. The config a
     * launcher hands over holds the importing config's resolved args and the imports as paths, so the process
     * that runs it loads an imported config again and would read the object a second time, later: the
     * generation a commit is conditioned on would no longer be the one of the position the run started from.
     */
    static ArgsStorage refusedInImport() {
        return new ArgsStorage("utils.storage is not available in a config read through system.imports: the"
                + " job that runs the config loads its imports again and would read the object a second time."
                + " Declare the arg in the importing config: its args are the imported config's too");
    }

    /** The content of the object, stripped of surrounding white space. The object must exist. */
    public String read(final String path) {
        final VersionedObjectStore.Snapshot snapshot = snapshot(path);
        if(!snapshot.exists()) {
            throw new ReadException("utils.storage.read: " + path + " does not exist. Give the value to"
                    + " use while it does not (the first run) as a second argument:"
                    + " utils.storage.read('" + path + "', '<initial value>')");
        }
        return content(path, snapshot);
    }

    /** The content of the object, stripped of surrounding white space, or {@code defaultValue} when it does not exist. */
    public String read(final String path, final String defaultValue) {
        final VersionedObjectStore.Snapshot snapshot = snapshot(path);
        if(!snapshot.exists()) {
            return defaultValue;
        }
        return content(path, snapshot);
    }

    /**
     * The generation of the object as this config load read it, {@code 0} when it does not exist: the value to
     * give a write that must not replace what another run wrote in the meantime ({@code 0} is "create only").
     */
    public String generation(final String path) {
        return String.valueOf(snapshot(path).generation());
    }

    private static String content(final String path, final VersionedObjectStore.Snapshot snapshot) {
        if(snapshot.bytes() == null) {
            // the size is a lower bound when the object is stored compressed
            throw new ReadException("utils.storage.read: " + path + " is larger than " + MAX_BYTES + " bytes ("
                    + snapshot.size() + " bytes). An object read into args holds one value");
        }
        final String content = snapshot.text().strip();
        if(!Config.isPlainArgText(content)) {
            // the content itself stays out of the message: it is not the config author's, and may be the attack
            throw new ReadException("utils.storage.read: the content of " + path + " must be a plain"
                    + " value: it is read into the config text and must not hold any of "
                    + Config.NON_PLAIN_ARG_CHARACTERS);
        }
        return content;
    }

    private VersionedObjectStore.Snapshot snapshot(final String path) {
        if(refusal != null) {
            throw new ReadException(refusal);
        }
        if(path == null || path.isBlank()) {
            throw new ReadException("utils.storage: the path must not be empty");
        }
        final VersionedObjectStore.Snapshot known = snapshots.get(path);
        if(known != null) {
            return known;
        }
        if(!VersionedObjectStore.supports(path)) {
            throw new ReadException("utils.storage reads Cloud Storage objects only (gs://bucket/object): " + path);
        }
        if(!VersionedObjectStore.namesObject(path)) {
            throw new ReadException("utils.storage: the path must name an object (gs://bucket/object): " + path);
        }
        try {
            final VersionedObjectStore.Snapshot snapshot = VersionedObjectStore.of(path).read(path, MAX_BYTES);
            snapshots.put(path, snapshot);
            return snapshot;
        } catch (final IOException | RuntimeException e) {
            // credentials, a malformed path: reported like a failed read
            throw new ReadException("utils.storage: failed to read " + path + ": " + e.getMessage(), e);
        }
    }

    @Override
    public String toString() {
        return "utils.storage";
    }

}
