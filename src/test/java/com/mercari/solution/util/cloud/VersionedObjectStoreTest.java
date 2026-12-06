package com.mercari.solution.util.cloud;

import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.api.services.storage.Storage;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.function.Function;

/**
 * The Cloud Storage implementation of {@link VersionedObjectStore} against canned answers: what it makes of
 * the answers that only Cloud Storage gives (a bucket that does not exist, an object larger than its stored
 * size). The requests themselves are covered against an emulator by {@code VersionedObjectStoreIT}.
 */
public class VersionedObjectStoreTest {

    private static final String PATH = "gs://example-bucket/state/position.txt";

    /** A store whose requests are answered by {@code answers}, from the request URL. */
    private static VersionedObjectStore store(final Function<String, MockLowLevelHttpResponse> answers) {
        final MockHttpTransport transport = new MockHttpTransport() {
            @Override
            public LowLevelHttpRequest buildRequest(final String method, final String url) {
                return new MockLowLevelHttpRequest(url) {
                    @Override
                    public LowLevelHttpResponse execute() {
                        return answers.apply(url);
                    }
                };
            }
        };
        final Storage storage = new Storage.Builder(transport, GsonFactory.getDefaultInstance(), request -> {})
                .setApplicationName("VersionedObjectStoreTest")
                .build();
        return new VersionedObjectStore.GcsStore(storage);
    }

    private static boolean isList(final String url) {
        return url.contains("/b/example-bucket/o?");
    }

    private static boolean isMedia(final String url) {
        return url.contains("alt=media");
    }

    private static MockLowLevelHttpResponse json(final int status, final String body) {
        return new MockLowLevelHttpResponse()
                .setStatusCode(status)
                .setContentType("application/json; charset=UTF-8")
                .setContent(body);
    }

    private static MockLowLevelHttpResponse error(final int status, final String reason, final String message) {
        return json(status, "{\"error\":{\"code\":" + status + ",\"message\":\"" + message + "\",\"errors\":[{"
                + "\"message\":\"" + message + "\",\"domain\":\"global\",\"reason\":\"" + reason + "\"}]}}");
    }

    private static MockLowLevelHttpResponse media(final String content) {
        return new MockLowLevelHttpResponse()
                .setStatusCode(200)
                .setContentType("text/plain")
                .setContent(content);
    }

    @Test
    public void testObjectThatDoesNotExistInABucketThatDoes() throws Exception {
        final VersionedObjectStore store = store(url -> isList(url)
                ? json(200, "{\"kind\":\"storage#objects\"}")
                : error(404, "notFound", "No such object: example-bucket/state/position.txt"));
        final VersionedObjectStore.Snapshot snapshot = store.read(PATH, 4096);
        Assertions.assertFalse(snapshot.exists());
        Assertions.assertNull(snapshot.bytes());
    }

    /** Both are a 404: a mistyped bucket must not read as "no object yet", which is what a first run finds. */
    @Test
    public void testBucketThatDoesNotExistIsNotAMissingObject() {
        final VersionedObjectStore store = store(url -> error(404, "notFound", "The specified bucket does not exist."));
        final IOException e = Assertions.assertThrows(IOException.class, () -> store.read(PATH, 4096));
        Assertions.assertTrue(e.getMessage().contains("bucket example-bucket does not exist"), e.getMessage());
    }

    /** When the listing says nothing about the bucket, the 404 of the object stands. */
    @Test
    public void testListingRefusedLeavesTheObjectNotFound() throws Exception {
        final VersionedObjectStore store = store(url -> isList(url)
                ? error(403, "forbidden", "does not have storage.objects.list access")
                : error(404, "notFound", "No such object: example-bucket/state/position.txt"));
        Assertions.assertFalse(store.read(PATH, 4096).exists());
    }

    /** Any other failure of the read is one: only "not found" is an answer. */
    @Test
    public void testForbiddenIsAnError() {
        final VersionedObjectStore store = store(url -> error(403, "forbidden", "does not have storage.objects.get access"));
        Assertions.assertThrows(IOException.class, () -> store.read(PATH, 4096));
    }

    @Test
    public void testReadReturnsTheContentWithItsGeneration() throws Exception {
        final VersionedObjectStore store = store(url -> isMedia(url)
                ? media("2026-03-01T00:00:00Z\n")
                : json(200, "{\"name\":\"state/position.txt\",\"generation\":\"7\",\"size\":\"21\"}"));
        final VersionedObjectStore.Snapshot snapshot = store.read(PATH, 4096);
        Assertions.assertEquals(7L, snapshot.generation());
        Assertions.assertEquals("2026-03-01T00:00:00Z\n", snapshot.text());

        // larger than the read allows, by its stored size: reported, not loaded
        final VersionedObjectStore.Snapshot large = store.read(PATH, 4);
        Assertions.assertEquals(7L, large.generation());
        Assertions.assertNull(large.bytes());
        Assertions.assertEquals(21L, large.size());
    }

    /**
     * An object stored compressed is decompressed when it is read: its stored size says nothing of how much
     * comes back. The limit holds on what is read.
     */
    @Test
    public void testLimitHoldsOnWhatIsReadNotOnTheStoredSize() throws Exception {
        final VersionedObjectStore store = store(url -> isMedia(url)
                ? media("1".repeat(100_000))
                : json(200, "{\"name\":\"state/position.txt\",\"generation\":\"7\",\"size\":\"40\"}"));
        final VersionedObjectStore.Snapshot snapshot = store.read(PATH, 4096);
        Assertions.assertTrue(snapshot.exists());
        Assertions.assertEquals(7L, snapshot.generation());
        Assertions.assertNull(snapshot.bytes());
        Assertions.assertTrue(snapshot.size() > 4096, String.valueOf(snapshot.size()));

        // exactly the limit is within it
        final VersionedObjectStore exact = store(url -> isMedia(url)
                ? media("1".repeat(4096))
                : json(200, "{\"name\":\"state/position.txt\",\"generation\":\"7\",\"size\":\"40\"}"));
        Assertions.assertEquals(4096, exact.read(PATH, 4096).bytes().length);
    }

    @Test
    public void testNamesObject() {
        for(final String path : new String[] {"gs://bucket/object", "gs://bucket/dir/object", "gs://bucket/dir/", "memory://name"}) {
            Assertions.assertTrue(VersionedObjectStore.namesObject(path), path);
        }
        for(final String path : new String[] {null, "", "gs://", "gs://bucket", "gs://bucket/", "gs:///object", "memory://",
                "s3://bucket/key", "/etc/hostname", "bucket/object"}) {
            Assertions.assertFalse(VersionedObjectStore.namesObject(path), String.valueOf(path));
        }
    }

}
