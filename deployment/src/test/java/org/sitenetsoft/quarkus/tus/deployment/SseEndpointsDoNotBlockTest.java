package org.sitenetsoft.quarkus.tus.deployment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import jakarta.enterprise.context.ApplicationScoped;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.sitenetsoft.quarkus.tus.runtime.model.UploadInfo;
import org.sitenetsoft.quarkus.tus.runtime.spi.UploadStore;

import io.quarkus.test.QuarkusExtensionTest;
import io.quarkus.test.common.http.TestHTTPResource;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.buffer.Buffer;

/**
 * The SSE endpoints look the upload up on the event loop and answer when the store does, even if
 * the store completes later on a thread of its own.
 */
@Timeout(30)
public class SseEndpointsDoNotBlockTest {

    private static final String KNOWN_ID = "550e8400-e29b-41d4-a716-446655440000";
    private static final String UNKNOWN_ID = "550e8400-e29b-41d4-a716-446655440001";

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClass(SlowStore.class));

    @TestHTTPResource("/tus/events/")
    URI events;

    @TestHTTPResource("/tus/progress/")
    URI progress;

    @BeforeEach
    public void resetStore() {
        SlowStore.lookupOnEventLoop = new CompletableFuture<>();
    }

    @Test
    public void eventsLookupRunsOnTheEventLoop() throws Exception {
        HttpResponse<InputStream> response = open(events, KNOWN_ID);
        try (BufferedReader body = reader(response)) {
            assertEquals(200, response.statusCode());
            assertEquals("event:connected", body.readLine());
            assertEquals("data:{\"uploadId\": \"" + KNOWN_ID + "\"}", body.readLine());
        }
        assertLookupOnEventLoop();
    }

    @Test
    public void progressLookupRunsOnTheEventLoop() throws Exception {
        HttpResponse<InputStream> response = open(progress, KNOWN_ID);
        try (InputStream body = response.body()) {
            assertEquals(200, response.statusCode());
        }
        assertLookupOnEventLoop();
    }

    @Test
    public void unknownUploadIsNotFoundWhenTheStoreAnswersLate() throws Exception {
        for (URI endpoint : List.of(events, progress)) {
            HttpResponse<InputStream> response = open(endpoint, UNKNOWN_ID);
            try (InputStream body = response.body()) {
                assertEquals(404, response.statusCode(), endpoint.getPath());
            }
        }
    }

    @Test
    public void malformedIdGetsAnErrorEventAndTheStreamEnds() throws Exception {
        HttpResponse<InputStream> response = open(events, "not-a-uuid");
        try (BufferedReader body = reader(response)) {
            assertEquals(200, response.statusCode());
            assertEquals("event:error", body.readLine());
            assertEquals("data:{\"error\": \"Invalid upload ID format\"}", body.readLine());
            assertEquals("", body.readLine());
            assertNull(body.readLine());
        }
    }

    private static void assertLookupOnEventLoop() throws Exception {
        assertTrue(SlowStore.lookupOnEventLoop.get(5, TimeUnit.SECONDS), "the lookup ran on a worker thread");
    }

    private static HttpResponse<InputStream> open(URI endpoint, String uploadId) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(endpoint.resolve(uploadId))
                .header("Accept", "text/event-stream")
                .timeout(Duration.ofSeconds(10))
                .build();
        return HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
                .send(request, HttpResponse.BodyHandlers.ofInputStream());
    }

    private static BufferedReader reader(HttpResponse<InputStream> response) {
        return new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8));
    }

    /** Answers each lookup after a delay, from a thread that is neither the caller nor an event loop. */
    @ApplicationScoped
    public static class SlowStore implements UploadStore {

        static volatile CompletableFuture<Boolean> lookupOnEventLoop = new CompletableFuture<>();

        @Override
        public Uni<Optional<UploadInfo>> findUploadInfo(String id) {
            lookupOnEventLoop.complete(Context.isOnEventLoopThread());
            Optional<UploadInfo> found = KNOWN_ID.equals(id) ? Optional.of(new UploadInfo()) : Optional.empty();
            return Uni.createFrom().completionStage(() -> CompletableFuture.supplyAsync(() -> found,
                    CompletableFuture.delayedExecutor(300, TimeUnit.MILLISECONDS)));
        }

        @Override
        public Uni<String> createUpload(UploadInfo info) {
            return Uni.createFrom().failure(new UnsupportedOperationException());
        }

        @Override
        public Uni<Void> updateUploadInfo(String id, UploadInfo info) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Long> stageChunk(String id, long offset, Multi<Buffer> data, long expectedLength) {
            return Uni.createFrom().failure(new UnsupportedOperationException());
        }

        @Override
        public Uni<Void> commitChunk(String id, long offset, long bytesStaged) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> abortChunk(String id, long offset) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> concatenate(String finalId, List<String> sourceIds) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Boolean> discardUpload(String id) {
            return Uni.createFrom().item(false);
        }

        @Override
        public Uni<Boolean> acquireLock(String id) {
            return Uni.createFrom().item(true);
        }

        @Override
        public Uni<Void> releaseLock(String id) {
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<List<String>> cleanupExpiredUploads() {
            return Uni.createFrom().item(List.of());
        }
    }
}
