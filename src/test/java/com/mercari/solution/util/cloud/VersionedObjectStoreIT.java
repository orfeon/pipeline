package com.mercari.solution.util.cloud;

import com.google.api.client.http.ByteArrayContent;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.services.storage.Storage;
import com.google.api.services.storage.model.Bucket;
import com.google.api.services.storage.model.StorageObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;

/**
 * Integration test (run via maven-failsafe: {@code mvn verify -DskipITs=false -Dit.test=VersionedObjectStoreIT})
 * for the Cloud Storage implementation of {@link VersionedObjectStore} against a Cloud Storage emulator
 * (fake-gcs-server) managed by Testcontainers: the requests are the ones the JSON API client sends to Cloud
 * Storage, with its root URL pointed at the emulator and no credentials.
 */
@Testcontainers
public class VersionedObjectStoreIT {

    private static final String BUCKET = "state";

    @Container
    private static final GenericContainer<?> emulator = new GenericContainer<>(
            DockerImageName.parse("fsouza/fake-gcs-server:1.52.2"))
            .withExposedPorts(4443)
            .withCommand("-scheme", "http", "-backend", "memory");

    private static Storage storage;
    private static VersionedObjectStore store;

    @BeforeAll
    static void setup() throws Exception {
        storage = new Storage.Builder(new NetHttpTransport(), GsonFactory.getDefaultInstance(), request -> {})
                .setRootUrl("http://" + emulator.getHost() + ":" + emulator.getMappedPort(4443) + "/")
                .setApplicationName("VersionedObjectStoreIT")
                .build();
        storage.buckets().insert("test-project", new Bucket().setName(BUCKET)).execute();
        store = new VersionedObjectStore.GcsStore(storage);
    }

    private static byte[] bytes(final String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    // a write by someone else: unconditional
    private static long put(final String object, final String content) throws Exception {
        final Storage.Objects.Insert insert = storage.objects()
                .insert(BUCKET, new StorageObject().setName(object), new ByteArrayContent("text/plain", bytes(content)));
        // one request: the emulator's resumable sessions point at its own host name
        insert.getMediaHttpUploader().setDirectUploadEnabled(true);
        return insert.execute().getGeneration();
    }

    @Test
    public void testObjectThatDoesNotExist() throws Exception {
        final VersionedObjectStore.Snapshot snapshot = store.read("gs://" + BUCKET + "/missing.txt", 4096);
        Assertions.assertFalse(snapshot.exists());
        Assertions.assertEquals(VersionedObjectStore.NOT_EXISTS, snapshot.generation());
        Assertions.assertNull(snapshot.bytes());
    }

    /** A bucket that does not exist is not "no object yet": a mistyped path must not read as a first run. */
    @Test
    public void testBucketThatDoesNotExist() {
        final java.io.IOException e = Assertions.assertThrows(java.io.IOException.class,
                () -> store.read("gs://no-such-bucket/missing.txt", 4096));
        Assertions.assertTrue(e.getMessage().contains("bucket no-such-bucket does not exist"), e.getMessage());
    }

    @Test
    public void testReadReturnsTheContentWithItsGeneration() throws Exception {
        final String path = "gs://" + BUCKET + "/read/position.txt";
        final long generation = put("read/position.txt", "2026-03-01T00:00:00Z\n");

        final VersionedObjectStore.Snapshot snapshot = store.read(path, 4096);
        Assertions.assertTrue(snapshot.exists());
        Assertions.assertEquals(generation, snapshot.generation());
        Assertions.assertEquals("2026-03-01T00:00:00Z\n", snapshot.text());

        // larger than the read allows: reported, not loaded
        final VersionedObjectStore.Snapshot large = store.read(path, 4);
        Assertions.assertEquals(generation, large.generation());
        Assertions.assertNull(large.bytes());
        Assertions.assertEquals(21L, large.size());
    }

    @Test
    public void testCreateOnly() throws Exception {
        final String path = "gs://" + BUCKET + "/create/position.txt";
        final long generation = store.write(path, bytes("first"), "text/plain", VersionedObjectStore.NOT_EXISTS);
        Assertions.assertNotEquals(VersionedObjectStore.NOT_EXISTS, generation);
        Assertions.assertEquals(generation, store.read(path, 4096).generation());

        Assertions.assertThrows(VersionedObjectStore.PreconditionFailedException.class,
                () -> store.write(path, bytes("second"), "text/plain", VersionedObjectStore.NOT_EXISTS));
        Assertions.assertEquals("first", store.read(path, 4096).text());
    }

    @Test
    public void testWriteIsConditionedOnTheGenerationRead() throws Exception {
        final String path = "gs://" + BUCKET + "/match/position.txt";
        put("match/position.txt", "100");

        final VersionedObjectStore.Snapshot read = store.read(path, 4096);
        final long written = store.write(path, bytes("200"), "text/plain", read.generation());
        Assertions.assertNotEquals(read.generation(), written);
        Assertions.assertEquals("200", store.read(path, 4096).text());
        Assertions.assertEquals(written, store.read(path, 4096).generation());

        // the generation that was read is gone: a writer still holding it is refused, and nothing changes
        Assertions.assertThrows(VersionedObjectStore.PreconditionFailedException.class,
                () -> store.write(path, bytes("150"), "text/plain", read.generation()));
        Assertions.assertEquals("200", store.read(path, 4096).text());

        // an object another writer replaced
        final long other = put("match/position.txt", "300");
        Assertions.assertThrows(VersionedObjectStore.PreconditionFailedException.class,
                () -> store.write(path, bytes("250"), "text/plain", written));
        Assertions.assertEquals(other, store.read(path, 4096).generation());
    }

    @Test
    public void testEmptyContent() throws Exception {
        final String path = "gs://" + BUCKET + "/marker/_SUCCESS";
        store.write(path, new byte[0], "text/plain", VersionedObjectStore.NOT_EXISTS);
        final VersionedObjectStore.Snapshot snapshot = store.read(path, 0);
        Assertions.assertTrue(snapshot.exists());
        Assertions.assertEquals(0, snapshot.bytes().length);
    }

}
