package com.mercari.solution.config;

import com.mercari.solution.util.cloud.VersionedObjectStore;

import java.io.Serializable;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * {@code system.state} as a config declares it: the positions a batch pipeline keeps between runs
 * (docs/design/incremental-state.md §3.1). {@link State} is what a config load makes of it.
 *
 * <pre>
 * system:
 *   state:
 *     store: gs://bucket/state/events.json
 *     waits: [to_bigtable]
 *     cursors:
 *       window:
 *         initial: "2026-01-01T00:00:00Z"
 *         next: "${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}"
 * </pre>
 */
public class StateConfig implements Serializable {

    /** A cursor name is part of a placeholder ({@code ${state.<name>.from}}). */
    static final Pattern CURSOR_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

    /** {@code onEmpty}: the run goes on over the empty ranges (the default). */
    static final String ON_EMPTY_RUN = "run";
    /** {@code onEmpty}: the run does nothing. */
    static final String ON_EMPTY_SKIP = "skip";

    /** {@code onFailures}: the positions are not committed when a covered step routed a record to the failure sinks (the default). */
    static final String ON_FAILURES_REFUSE = "refuse";
    /** {@code onFailures}: they are committed all the same. */
    static final String ON_FAILURES_COMMIT = "commit";

    private String store;
    private List<String> waits;
    private String onEmpty;
    private String onFailures;
    // text, not a Boolean: it is given through an arg (commit: "${args.commit}"), and a Boolean would read
    // anything that is not "true" as false without a word
    private String commit;
    private LinkedHashMap<String, Cursor> cursors;

    public String getStore() {
        return store;
    }

    public List<String> getWaits() {
        return waits == null ? List.of() : waits;
    }

    /** True when a run whose ranges are all empty does nothing, instead of running over them. */
    public boolean skipsEmpty() {
        return ON_EMPTY_SKIP.equals(onEmpty);
    }

    /** False when a run reads the positions and stores none: a rehearsal, a range taken from a scratch store. */
    public boolean commits() {
        return commit == null || !"false".equals(commit.strip());
    }

    /** True when the positions are committed although a covered step routed records to the failure sinks. */
    public boolean commitsOverFailures() {
        return ON_FAILURES_COMMIT.equals(onFailures);
    }

    public Map<String, Cursor> getCursors() {
        return cursors == null ? Map.of() : cursors;
    }

    public static class Cursor implements Serializable {

        private String type;
        private String initial;
        private String next;

        /** The declared type, {@link Type#timestamp} when none is. Null for a name that is no type. */
        public Type getType() {
            return type == null ? Type.timestamp : Type.of(type);
        }

        public String getInitial() {
            return initial;
        }

        public String getNext() {
            return next;
        }

    }

    /**
     * What the positions of a cursor are. The type is how two positions are ordered — a run must not move a
     * position back — and it holds a position read from the store, which the config does not author, to more
     * than "a plain value". The text of a position is used as it is written: the type never reformats it.
     */
    public enum Type {

        /** ISO 8601 with an offset: {@code 2026-01-01T00:00:00Z}, {@code 2026-01-01T09:00:00+09:00}. */
        timestamp,
        /** ISO 8601: {@code 2026-01-01}. */
        date,
        /** A whole number of any size. */
        integer,
        /** Anything else, ordered as text (character by character). */
        string;

        static Type of(final String name) {
            for(final Type type : values()) {
                if(type.name().equals(name)) {
                    return type;
                }
            }
            return null;
        }

        /** The position as a value that can be compared. Throws IllegalArgumentException when the text is not one. */
        @SuppressWarnings("rawtypes")
        Comparable parse(final String text) {
            try {
                return switch (this) {
                    case timestamp -> parseTimestamp(text);
                    case date -> LocalDate.parse(text);
                    case integer -> new BigInteger(text);
                    case string -> text;
                };
            } catch (final RuntimeException e) {
                throw new IllegalArgumentException("not " + describe());
            }
        }

        private static Instant parseTimestamp(final String text) {
            try {
                return OffsetDateTime.parse(text).toInstant();
            } catch (final RuntimeException e) {
                return Instant.parse(text);
            }
        }

        /** Negative when {@code from} is before {@code until}, zero when they are the same position. */
        @SuppressWarnings("unchecked")
        int compare(final String from, final String until) {
            return parse(from).compareTo(parse(until));
        }

        String describe() {
            return switch (this) {
                case timestamp -> "a timestamp (ISO 8601 with an offset, e.g. 2026-01-01T00:00:00Z)";
                case date -> "a date (ISO 8601, e.g. 2026-01-01)";
                case integer -> "an integer";
                case string -> "a text";
            };
        }

    }

    /** What can be told from the declaration alone, before the store is read. */
    public List<String> validate() {
        final List<String> errorMessages = new ArrayList<>();
        if(store == null || store.isBlank()) {
            errorMessages.add("system.state.store must not be empty");
        } else if(!VersionedObjectStore.supports(store)) {
            errorMessages.add("system.state.store must be a Cloud Storage object (gs://bucket/object): " + store);
        } else if(!VersionedObjectStore.namesObject(store)) {
            errorMessages.add("system.state.store must name an object (gs://bucket/object): " + store);
        }

        if(waits == null || waits.isEmpty()) {
            errorMessages.add("system.state.waits must not be empty: name the steps (sinks or actions) whose"
                    + " completion commits the positions, or sinks.* for every sink. There is no default: a step"
                    + " that is not named can fail after the positions moved");
        } else {
            for(final String wait : waits) {
                if(wait == null || wait.isBlank()) {
                    errorMessages.add("system.state.waits must not hold an empty name");
                } else if(State.NAME.equals(wait)) {
                    errorMessages.add("system.state.waits must not name " + State.NAME + " itself");
                }
            }
        }

        if(onEmpty != null && !ON_EMPTY_RUN.equals(onEmpty) && !ON_EMPTY_SKIP.equals(onEmpty)) {
            errorMessages.add("system.state.onEmpty must be run or skip: " + onEmpty);
        }

        if(commit != null && !"true".equals(commit.strip()) && !"false".equals(commit.strip())) {
            errorMessages.add("system.state.commit must be true or false: " + commit);
        }

        if(onFailures != null && !ON_FAILURES_REFUSE.equals(onFailures) && !ON_FAILURES_COMMIT.equals(onFailures)) {
            errorMessages.add("system.state.onFailures must be refuse or commit: " + onFailures);
        }

        if(cursors == null || cursors.isEmpty()) {
            errorMessages.add("system.state.cursors must not be empty");
        } else {
            for(final Map.Entry<String, Cursor> entry : cursors.entrySet()) {
                final String prefix = "system.state.cursors." + entry.getKey();
                if(!CURSOR_NAME.matcher(entry.getKey()).matches()) {
                    errorMessages.add(prefix + ": a cursor name holds letters, digits and _ only, and does not"
                            + " start with a digit");
                }
                final Cursor cursor = entry.getValue();
                if(cursor == null) {
                    errorMessages.add(prefix + " must not be empty");
                    continue;
                }
                if(cursor.getType() == null) {
                    errorMessages.add(prefix + ".type must be one of timestamp, date, integer, string: " + cursor.type);
                }
                if(cursor.initial == null || cursor.initial.isBlank()) {
                    errorMessages.add(prefix + ".initial must not be empty: it is the position before any run has"
                            + " committed");
                }
                if(cursor.next == null || cursor.next.isBlank()) {
                    errorMessages.add(prefix + ".next must not be empty: it is the position this run commits");
                }
            }
        }
        return errorMessages;
    }

}
