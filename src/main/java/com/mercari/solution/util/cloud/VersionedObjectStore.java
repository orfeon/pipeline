package com.mercari.solution.util.cloud;

import com.google.api.client.http.ByteArrayContent;
import com.google.api.client.http.HttpResponseException;
import com.google.api.services.storage.Storage;
import com.google.api.services.storage.model.StorageObject;
import com.google.common.io.ByteStreams;
import com.mercari.solution.util.cloud.google.StorageUtil;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Small objects read together with their generation and written on the condition that the generation
 * is still the one that was read: the compare-and-set a position kept between runs needs
 * (docs/design/incremental-state.md §4.2, §4.4).
 * <p>
 * A generation identifies one version of an object; {@link #NOT_EXISTS} stands for "there is no
 * object", both as what a read found and as the condition of a write (create only).
 * <p>
 * Stores: Cloud Storage ({@code gs://bucket/object}) and, for tests, an in-process one
 * ({@code memory://name}, see {@link #memory()}). Other paths are refused — a local file among them:
 * a read with the identity of the process that loads a config must not reach its file system.
 */
public interface VersionedObjectStore {

    /** The generation of an object that does not exist. */
    long NOT_EXISTS = 0L;

    String MEMORY_PREFIX = "memory://";
    String GCS_PREFIX = "gs://";

    /**
     * An object as one read found it.
     *
     * @param bytes      the content; null when the object does not exist or is larger than the read allowed
     * @param generation the generation of that content, {@link #NOT_EXISTS} when the object does not exist
     * @param size       the size of the object in bytes, 0 when it does not exist; for an object larger than
     *                   the read allowed it is a lower bound when the object is stored compressed
     */
    record Snapshot(byte[] bytes, long generation, long size) {

        public boolean exists() {
            return generation != NOT_EXISTS;
        }

        /** The content as UTF-8 text, null when {@link #bytes} is. */
        public String text() {
            return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
        }

    }

    /** The object is not at the generation a write was conditioned on: nothing was written. */
    class PreconditionFailedException extends IOException {

        public PreconditionFailedException(final String message) {
            super(message);
        }

    }

    /**
     * Reads the object and the generation of what was read. An object larger than {@code maxBytes}
     * is reported with its generation and size, without its content.
     */
    Snapshot read(String path, int maxBytes) throws IOException;

    /**
     * Writes the object if it is at {@code ifGenerationMatch} ({@link #NOT_EXISTS}: if it does not
     * exist).
     *
     * @return the generation of the object written
     * @throws PreconditionFailedException when the object is at another generation
     */
    long write(String path, byte[] bytes, String contentType, long ifGenerationMatch) throws IOException;

    static boolean supports(final String path) {
        return path != null && (path.startsWith(GCS_PREFIX) || path.startsWith(MEMORY_PREFIX));
    }

    /**
     * True when a store serves the path and the path names an object in it: {@code gs://bucket} and
     * {@code gs://bucket/} name none. For what can be told about a path before anything is read or written.
     */
    static boolean namesObject(final String path) {
        if(path == null) {
            return false;
        }
        if(path.startsWith(MEMORY_PREFIX)) {
            return path.length() > MEMORY_PREFIX.length();
        }
        if(!path.startsWith(GCS_PREFIX)) {
            return false;
        }
        final String rest = path.substring(GCS_PREFIX.length());
        final int slash = rest.indexOf('/');
        return slash > 0 && slash < rest.length() - 1;
    }

    /** The store of the path. Throws IllegalArgumentException for a path no store serves. */
    static VersionedObjectStore of(final String path) {
        if(path != null && path.startsWith(MEMORY_PREFIX)) {
            return memory();
        }
        if(path != null && path.startsWith(GCS_PREFIX)) {
            return new GcsStore(StorageUtil.storage());
        }
        throw new IllegalArgumentException("not a Cloud Storage path (gs://bucket/object): " + path);
    }

    /** The in-process store behind {@code memory://} paths, for tests. */
    static MemoryStore memory() {
        return MemoryStore.INSTANCE;
    }

    final class GcsStore implements VersionedObjectStore {

        // a read is the metadata, then the content of that generation: when the generation is gone in
        // between (the object was replaced and the bucket keeps no versions) the read starts over
        private static final int READ_ATTEMPTS = 3;

        private final Storage storage;

        public GcsStore(final Storage storage) {
            this.storage = storage;
        }

        @Override
        public Snapshot read(final String path, final int maxBytes) throws IOException {
            final String[] paths = StorageUtil.parseGcsPath(path);
            for(int attempt = 1; ; attempt++) {
                final StorageObject object;
                try {
                    object = storage.objects().get(paths[0], paths[1]).execute();
                } catch (final HttpResponseException e) {
                    if(e.getStatusCode() == 404) {
                        requireBucket(paths[0]);
                        return new Snapshot(null, NOT_EXISTS, 0L);
                    }
                    throw e;
                }
                final long generation = object.getGeneration();
                final long size = object.getSize() == null ? 0L : object.getSize().longValue();
                if(size > maxBytes) {
                    return new Snapshot(null, generation, size);
                }
                try(final InputStream is = storage.objects()
                        .get(paths[0], paths[1])
                        .setGeneration(generation)
                        .executeMediaAsInputStream()) {
                    // The size is the stored one. An object stored with Content-Encoding: gzip is decompressed
                    // on the way and can be far larger, so the limit is held on what is actually read.
                    final byte[] bytes = ByteStreams.toByteArray(ByteStreams.limit(is, maxBytes + 1L));
                    if(bytes.length > maxBytes) {
                        return new Snapshot(null, generation, Math.max(size, bytes.length));
                    }
                    return new Snapshot(bytes, generation, size);
                } catch (final HttpResponseException e) {
                    if(e.getStatusCode() != 404 || attempt >= READ_ATTEMPTS) {
                        throw e;
                    }
                }
            }
        }

        /**
         * Cloud Storage answers 404 for an object that does not exist and for a bucket that does not. Only
         * the first is "nothing was written yet": a mistyped bucket must not read as a first run. Listing
         * the bucket tells them apart with the permission the 404 already implies (without
         * storage.objects.list a missing object is answered 403, not 404).
         */
        private void requireBucket(final String bucket) throws IOException {
            try {
                storage.objects().list(bucket).setMaxResults(1L).setFields("kind").execute();
            } catch (final HttpResponseException e) {
                if(e.getStatusCode() == 404) {
                    throw new IOException("bucket " + bucket + " does not exist");
                }
                // no answer about the bucket (the listing itself is refused): the object is what was not found
            }
        }

        @Override
        public long write(final String path, final byte[] bytes, final String contentType, final long ifGenerationMatch) throws IOException {
            final String[] paths = StorageUtil.parseGcsPath(path);
            final StorageObject object = new StorageObject()
                    .setName(paths[1])
                    .setContentType(contentType);
            try {
                final Storage.Objects.Insert insert = storage.objects()
                        .insert(paths[0], object, new ByteArrayContent(contentType, bytes))
                        .setIfGenerationMatch(ifGenerationMatch);
                // one request: a small object needs no resumable session
                insert.getMediaHttpUploader().setDirectUploadEnabled(true);
                return insert.execute().getGeneration();
            } catch (final HttpResponseException e) {
                if(e.getStatusCode() == 412) {
                    throw new PreconditionFailedException(path + " is not at generation " + ifGenerationMatch);
                }
                throw e;
            }
        }

    }

    final class MemoryStore implements VersionedObjectStore {

        private static final MemoryStore INSTANCE = new MemoryStore();

        private final Map<String, Snapshot> objects = new ConcurrentHashMap<>();

        private MemoryStore() {}

        @Override
        public Snapshot read(final String path, final int maxBytes) {
            final Snapshot snapshot = objects.get(path);
            if(snapshot == null) {
                return new Snapshot(null, NOT_EXISTS, 0L);
            }
            if(snapshot.size() > maxBytes) {
                return new Snapshot(null, snapshot.generation(), snapshot.size());
            }
            return snapshot;
        }

        @Override
        public long write(final String path, final byte[] bytes, final String contentType, final long ifGenerationMatch) throws PreconditionFailedException {
            final long[] written = new long[1];
            objects.compute(path, (key, current) -> {
                final long generation = current == null ? NOT_EXISTS : current.generation();
                if(generation != ifGenerationMatch) {
                    return current;
                }
                written[0] = generation + 1;
                return new Snapshot(bytes.clone(), written[0], bytes.length);
            });
            if(written[0] == 0L) {
                throw new PreconditionFailedException(path + " is not at generation " + ifGenerationMatch);
            }
            return written[0];
        }

        /** Puts the object whatever is there, as another writer would. Returns its generation. */
        public long put(final String path, final String content) {
            final byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
            return objects.compute(path, (key, current) -> new Snapshot(
                    bytes, (current == null ? NOT_EXISTS : current.generation()) + 1, bytes.length)).generation();
        }

        /** The content of the object, null when it does not exist. */
        public String get(final String path) {
            final Snapshot snapshot = objects.get(path);
            return snapshot == null ? null : snapshot.text();
        }

        public void delete(final String path) {
            objects.remove(path);
        }

    }

}
