package org.sitenetsoft.quarkus.tus.client.runtime;

import io.smallrye.mutiny.Multi;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.tus.client.runtime.ScriptedTusServer.Canned;
import org.sitenetsoft.quarkus.tus.client.runtime.error.TusCapabilityException;
import org.sitenetsoft.quarkus.tus.client.runtime.error.TusClientException;
import org.sitenetsoft.quarkus.tus.client.runtime.error.TusPayloadTooLargeException;
import org.sitenetsoft.quarkus.tus.client.runtime.error.TusServerErrorException;
import org.sitenetsoft.quarkus.tus.client.runtime.model.TusUploadProgress;
import org.sitenetsoft.quarkus.tus.client.runtime.source.UploadSource;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TusClientTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private Vertx vertx;
    private ScriptedTusServer server;
    private TusClient client;

    @BeforeEach
    void setUp() throws InterruptedException {
        vertx = Vertx.vertx();
        server = new ScriptedTusServer(vertx);
        server.start();
        client = TusClient.create(vertx, TusClientOptions.builder(server.url()).build());
    }

    @AfterEach
    void tearDown() {
        client.close();
        server.close();
        vertx.close();
    }

    private void enqueueOptions(String... extensions) {
        var headers = new java.util.LinkedHashMap<String, String>();
        headers.put("Tus-Resumable", "1.0.0");
        headers.put("Tus-Version", "1.0.0");
        headers.put("Tus-Extension", String.join(",", extensions));
        boolean advertisesChecksum = List.of(extensions).stream()
                .anyMatch(ext -> List.of(ext.split(",")).contains("checksum"));
        if (advertisesChecksum) {
            // Only sha1 is advertised: the tests that need checksum support only ever request sha1,
            // so this stays minimal rather than pre-emptively listing sha256/md5 too.
            headers.put("Tus-Checksum-Algorithm", "sha1");
        }
        server.enqueue(ScriptedTusServer.Canned.of(204, headers));
    }

    /**
     * A trivial in-memory, fully replayable {@link UploadSource}: {@code slice(offset)} is called
     * once per chunk by the upload loop, so a one-shot source (consumable only once, from offset
     * zero) can't stand in here the way it can for a single creation-with-upload body.
     */
    private static UploadSource sourceOf(String text) {
        Buffer data = Buffer.buffer(text, StandardCharsets.UTF_8.name());
        return new UploadSource() {
            @Override
            public long length() {
                return data.length();
            }

            @Override
            public Multi<Buffer> slice(long fromOffset) {
                return Multi.createFrom().item(data.getBuffer((int) fromOffset, data.length()));
            }
        };
    }

    @Test
    void httpClientOptionsHookOnTheClientOptionsReachesTheVertxClient() {
        client.close();
        var invoked = new AtomicBoolean(false);
        client = TusClient.create(vertx, TusClientOptions.builder(server.url())
                .httpClientOptions(opts -> invoked.set(true))
                .build());
        assertTrue(invoked.get(), "TusClient.create must apply the hook when building the HTTP client");
    }

    @Test
    void aFailedCapabilitiesFetchDoesNotPoisonEveryLaterUpload() {
        // options().memoize().indefinitely() replays whatever the FIRST call produced, forever --
        // including a failure. A transient OPTIONS failure (server hiccup, cold start) must not
        // wedge the client for its whole lifetime: the next upload should retry the fetch, not
        // just replay the old failure.
        server.enqueue(ScriptedTusServer.Canned.of(500, Map.of("Tus-Resumable", "1.0.0")));
        assertThrows(TusServerErrorException.class, () ->
                client.upload(TusUploadRequest.builder(sourceOf("hello world")).chunkSize(4).build())
                        .await().atMost(TIMEOUT));

        enqueueOptions("creation");
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "11")));
        var result = client.upload(TusUploadRequest.builder(sourceOf("hello world")).chunkSize(11).build())
                .await().atMost(TIMEOUT);
        assertEquals(11, result.bytesUploaded());
    }

    @Test
    void uploadsInChunksAndReportsProgress() {
        // 11 bytes, chunk 4 -> create, then PATCH offsets 0,4,8
        enqueueOptions("creation");
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "4")));
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "8")));
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "11")));
        var progress = new ArrayList<TusUploadProgress>();
        var result = client.upload(TusUploadRequest.builder(sourceOf("hello world"))
                .chunkSize(4).onProgress(progress::add).build()).await().atMost(TIMEOUT);
        assertEquals(11, result.bytesUploaded());
        assertEquals(List.of("OPTIONS", "POST", "PATCH", "PATCH", "PATCH"),
                server.recorded().stream().map(ScriptedTusServer.Recorded::method).toList());
        assertEquals("8", server.recorded().get(4).headers().get("Upload-Offset"));
        assertEquals(11L, progress.getLast().bytesSent());
    }

    @Test
    void aVeryLongChunkLoopDoesNotOverflowTheStack() {
        // 20,000 one-byte chunks. The chunk loop used to be a recursive Uni chain -- each chunk
        // nested one more flatMap -- so on completion the stack unwound through every earlier
        // chunk's frame; at this depth that is a StackOverflowError, which the Vert.x event loop
        // swallows, leaving the Uni hanging forever rather than failing. The loop must be
        // iterative: constant stack depth regardless of chunk count.
        int chunks = 20_000;
        enqueueOptions("creation");
        server.enqueue(Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        for (int i = 1; i <= chunks; i++) {
            server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", Integer.toString(i))));
        }
        var result = client.upload(TusUploadRequest.builder(sourceOf("x".repeat(chunks))).chunkSize(1).build())
                .await().atMost(Duration.ofSeconds(120));
        assertEquals(chunks, result.bytesUploaded());
        assertEquals(chunks, server.recorded().stream().filter(r -> r.method().equals("PATCH")).count());
    }

    @Test
    void bufferLimiterTruncatesTheFinalBufferAcrossBufferBoundaries() {
        Multi<Buffer> upstream = Multi.createFrom().items(
                Buffer.buffer("ab"), Buffer.buffer("cde"), Buffer.buffer("fghij"));
        List<Buffer> emitted = BufferLimiter.limit(upstream, 6).collect().asList().await().atMost(TIMEOUT);
        Buffer joined = Buffer.buffer();
        emitted.forEach(joined::appendBuffer);
        assertEquals("abcdef", joined.toString(StandardCharsets.UTF_8.name()));
    }

    @Test
    void bufferLimiterEmitsEverythingWhenTheLimitExactlyMatchesTheUpstream() {
        // The boundary case: maxBytes == the upstream's true length (what uploadRange always passes,
        // since it computes len = min(chunkSize, remaining)) must NOT be treated as a short read.
        Multi<Buffer> upstream = Multi.createFrom().items(Buffer.buffer("ab"), Buffer.buffer("cd"));
        List<Buffer> emitted = BufferLimiter.limit(upstream, 4).collect().asList().await().atMost(TIMEOUT);
        Buffer joined = Buffer.buffer();
        emitted.forEach(joined::appendBuffer);
        assertEquals("abcd", joined.toString(StandardCharsets.UTF_8.name()));
    }

    @Test
    void bufferLimiterCancelsUpstreamEvenWhenTheCapIsHitDuringSynchronousDelivery() {
        AtomicBoolean cancelled = new AtomicBoolean(false);
        // Multi.createFrom().items(...) delivers every item synchronously, inside the subscribe()
        // call itself -- so the cap is reached (and cancellation requested) before subscribe() has
        // even returned the Cancellable to store.
        Multi<Buffer> upstream = Multi.createFrom().items(
                        Buffer.buffer("ab"), Buffer.buffer("cd"), Buffer.buffer("ef"))
                .onCancellation().invoke(() -> cancelled.set(true));
        BufferLimiter.limit(upstream, 2).collect().asList().await().atMost(TIMEOUT);
        assertTrue(cancelled.get(), "upstream must be cancelled once the cap is reached, even synchronously");
    }

    @Test
    void bufferLimiterCancelsTheUpstreamWhenTheDownstreamCancels() {
        // A cancelled or failed PATCH cancels its body Multi; that must reach the source (so a
        // FileUploadSource closes its file) instead of the limiter reading on until maxBytes.
        AtomicBoolean cancelled = new AtomicBoolean(false);
        Multi<Buffer> neverEnding = Multi.createFrom().<Buffer>emitter(e -> e.emit(Buffer.buffer("ab")))
                .onCancellation().invoke(() -> cancelled.set(true));
        var subscriber = BufferLimiter.limit(neverEnding, 100).subscribe()
                .withSubscriber(io.smallrye.mutiny.helpers.test.AssertSubscriber.<Buffer>create(1));
        subscriber.awaitItems(1);
        subscriber.cancel();
        assertTrue(cancelled.get(), "cancelling the limited stream must cancel the upstream subscription");
    }

    @Test
    void bufferLimiterPropagatesDownstreamDemandInsteadOfDrainingEagerly() {
        // Requesting Long.MAX_VALUE upstream read the whole chunk at disk speed into the emitter's
        // queue regardless of how fast the request body was being written; demand must flow
        // through one-for-one so the source is paced by the PATCH.
        var requested = new java.util.concurrent.atomic.AtomicLong(0);
        Multi<Buffer> upstream = Multi.createFrom().<Buffer>emitter(e -> e.onRequest(n -> {
            requested.addAndGet(n);
            for (long i = 0; i < Math.min(n, 1000); i++) {
                e.emit(Buffer.buffer("a"));
            }
        }));
        var subscriber = BufferLimiter.limit(upstream, 100).subscribe()
                .withSubscriber(io.smallrye.mutiny.helpers.test.AssertSubscriber.<Buffer>create(0));
        assertEquals(0, requested.get(), "nothing requested downstream, so nothing requested upstream");
        subscriber.request(2);
        subscriber.awaitItems(2);
        assertEquals(2, requested.get());
        subscriber.cancel();
    }

    @Test
    void bufferLimiterFailsWithATypedExceptionNamingBothLengthsOnAShortRead() {
        Multi<Buffer> upstream = Multi.createFrom().items(Buffer.buffer("ab"), Buffer.buffer("cd"));
        TusClientException e = assertThrows(TusClientException.class,
                () -> BufferLimiter.limit(upstream, 10).collect().asList().await().atMost(TIMEOUT));
        assertTrue(e.getMessage().contains("10"), "message should name the expected length: " + e.getMessage());
        assertTrue(e.getMessage().contains("4"), "message should name the actual length: " + e.getMessage());
    }

    @Test
    void transientServerErrorResyncsWithHeadAndResumes() {
        client.close();
        client = TusClient.create(vertx,
                TusClientOptions.builder(server.url()).retryBackoff(Duration.ofMillis(10)).build());
        enqueueOptions("creation");
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "4")));
        server.enqueue(ScriptedTusServer.Canned.of(500, Map.of("Tus-Resumable", "1.0.0")));                       // PATCH @4 dies
        server.enqueue(ScriptedTusServer.Canned.of(200, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "4"))); // HEAD resync
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "8")));
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "11")));
        var result = client.upload(TusUploadRequest.builder(sourceOf("hello world"))
                .chunkSize(4).build()).await().atMost(TIMEOUT);
        assertEquals(11, result.bytesUploaded());
        // Real sequence: OPTIONS(0), POST(1), PATCH-succeeds(2), PATCH-500(3), HEAD-resync(4), PATCH(5), PATCH(6).
        assertEquals("HEAD", server.recorded().get(4).method());   // the resync
    }

    @Test
    void lockedUploadIsRetriedAfterAResync() {
        // 423 Locked: the server still holds the lock from a PATCH whose connection dropped, and it
        // is released moments later -- transient by nature, so it must be retried (with the usual
        // backoff + HEAD resync), not treated as a fatal client error.
        client.close();
        client = TusClient.create(vertx,
                TusClientOptions.builder(server.url()).retryBackoff(Duration.ofMillis(10)).build());
        enqueueOptions("creation");
        server.enqueue(Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(Canned.of(423, Map.of("Tus-Resumable", "1.0.0")));                        // PATCH @0 locked
        server.enqueue(Canned.of(200, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "0")));  // HEAD resync
        server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "11")));
        var result = client.upload(TusUploadRequest.builder(sourceOf("hello world")).chunkSize(11).build())
                .await().atMost(TIMEOUT);
        assertEquals(11, result.bytesUploaded());
        assertEquals(List.of("OPTIONS", "POST", "PATCH", "HEAD", "PATCH"),
                server.recorded().stream().map(ScriptedTusServer.Recorded::method).toList());
    }

    @Test
    void lockedUploadIsRetriedInTheParallelPathToo() {
        client.close();
        client = TusClient.create(vertx,
                TusClientOptions.builder(server.url()).retryBackoff(Duration.ofMillis(10)).build());
        enqueueOptions("creation,concatenation");
        server.route("POST", "/tus",
                Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/p0")),
                Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/p1")),
                Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/final")));
        server.route("PATCH", "/tus/p0", Canned.of(423, Map.of("Tus-Resumable", "1.0.0")));
        server.route("HEAD", "/tus/p0", Canned.of(200, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "0")));
        // Which range lands on which partial depends on arrival order, so each PATCH answer
        // acknowledges the bytes that PATCH carried.
        for (String partial : List.of("/tus/p0", "/tus/p1")) {
            server.handle("PATCH", partial, r -> Canned.of(204, Map.of("Tus-Resumable", "1.0.0",
                    "Upload-Offset", String.valueOf(r.body().length()))));
        }
        var result = client.upload(TusUploadRequest.builder(sourceOf("hello world")).parallelism(2).chunkSize(6).build())
                .await().atMost(TIMEOUT);
        assertEquals(11, result.bytesUploaded());
        assertEquals(1, server.recorded().stream().filter(r -> r.method().equals("HEAD")).count());
    }

    @Test
    void aFailedResyncHeadIsRetriedUnderTheSameBudget() {
        // PATCH fails, then the HEAD resync itself fails once (the same outage that killed the
        // PATCH is still going on), then HEAD succeeds and the upload completes. The HEAD failure
        // must be retried under the same backoff and budget rather than ending the upload with
        // retries still unspent.
        client.close();
        client = TusClient.create(vertx,
                TusClientOptions.builder(server.url()).retryBackoff(Duration.ofMillis(10)).build());
        enqueueOptions("creation");
        server.enqueue(Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(Canned.of(500, Map.of("Tus-Resumable", "1.0.0")));                        // PATCH dies
        server.enqueue(Canned.of(503, Map.of("Tus-Resumable", "1.0.0")));                        // HEAD dies too
        server.enqueue(Canned.of(200, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "0")));  // HEAD ok
        server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "11")));
        var result = client.upload(TusUploadRequest.builder(sourceOf("hello world")).chunkSize(11).build())
                .await().atMost(TIMEOUT);
        assertEquals(11, result.bytesUploaded());
        assertEquals(List.of("OPTIONS", "POST", "PATCH", "HEAD", "HEAD", "PATCH"),
                server.recorded().stream().map(ScriptedTusServer.Recorded::method).toList());
    }

    @Test
    void failedResyncHeadsSpendTheRetryBudget() {
        // maxRetries = 3: PATCH 500 (attempt 1), HEAD 500 (attempt 2), HEAD 500 (attempt 3),
        // HEAD 500 (would be attempt 4 -> exhausted). No further request must go out.
        client.close();
        client = TusClient.create(vertx,
                TusClientOptions.builder(server.url()).retryBackoff(Duration.ofMillis(10)).build());
        enqueueOptions("creation");
        server.enqueue(Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        for (int i = 0; i < 5; i++) {
            server.enqueue(Canned.of(500, Map.of("Tus-Resumable", "1.0.0")));
        }
        assertThrows(TusServerErrorException.class, () ->
                client.upload(TusUploadRequest.builder(sourceOf("hello world")).chunkSize(11).build())
                        .await().atMost(TIMEOUT));
        assertEquals(List.of("OPTIONS", "POST", "PATCH", "HEAD", "HEAD", "HEAD"),
                server.recorded().stream().map(ScriptedTusServer.Recorded::method).toList());
    }

    @Test
    void nonRetryableClientErrorFailsFast() {
        enqueueOptions("creation");
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(ScriptedTusServer.Canned.of(413, Map.of("Tus-Resumable", "1.0.0")));
        assertThrows(TusPayloadTooLargeException.class, () ->
                client.upload(TusUploadRequest.builder(sourceOf("hello world")).chunkSize(4).build())
                        .await().atMost(TIMEOUT));
        assertEquals(3, server.recorded().size());                 // no retry happened
    }

    @Test
    void retriesAreBoundedByMaxRetries() {
        client.close();
        client = TusClient.create(vertx,
                TusClientOptions.builder(server.url()).retryBackoff(Duration.ofMillis(10)).build());
        enqueueOptions("creation");
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        for (int i = 0; i < 4; i++) {                              // 1 try + 3 retries, all 500
            server.enqueue(ScriptedTusServer.Canned.of(500, Map.of("Tus-Resumable", "1.0.0")));
            server.enqueue(ScriptedTusServer.Canned.of(200, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "0")));
        }
        assertThrows(TusServerErrorException.class, () ->
                client.upload(TusUploadRequest.builder(sourceOf("hello world")).chunkSize(4).build())
                        .await().atMost(TIMEOUT));
    }

    @Test
    void retryBudgetIsPerUploadNotPerChunk() {
        // Two chunks succeed, then the last chunk (offset 8 -> 11) fails persistently. The retry
        // budget is a single counter for the whole upload, not one counter per already-succeeded
        // chunk's recursion frame -- so this must total exactly 1 initial + 3 retries = 4 failing
        // PATCHes on the last chunk (6 PATCHes overall), not 4 retries multiplied by every frame that
        // chunk's failure bubbles through (which is what a per-frame retry budget produces).
        client.close();
        client = TusClient.create(vertx,
                TusClientOptions.builder(server.url()).retryBackoff(Duration.ofMillis(10)).build());
        enqueueOptions("creation");
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "4")));
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "8")));
        for (int i = 0; i < 4; i++) {                              // last chunk: 1 try + 3 retries, all 500
            server.enqueue(ScriptedTusServer.Canned.of(500, Map.of("Tus-Resumable", "1.0.0")));
            server.enqueue(ScriptedTusServer.Canned.of(200, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "8")));
        }
        assertThrows(TusServerErrorException.class, () ->
                client.upload(TusUploadRequest.builder(sourceOf("hello world")).chunkSize(4).build())
                        .await().atMost(TIMEOUT));
        long patchCount = server.recorded().stream().filter(r -> r.method().equals("PATCH")).count();
        assertEquals(6, patchCount,
                "2 successful chunks + (1 initial + 3 retries) on the persistently failing last chunk");
        long headCount = server.recorded().stream().filter(r -> r.method().equals("HEAD")).count();
        assertEquals(3, headCount, "a resync after each of the first 3 failures, none after the exhausting 4th");
        // OPTIONS + POST + 6 PATCH + 3 HEAD = 11: the 8th (surplus) canned response for the 4th HEAD
        // resync must be left unconsumed, proving the loop stopped instead of retrying past the bound.
        assertEquals(11, server.recorded().size());
    }

    @Test
    void oneShotSourceCannotResume() {
        // A one-shot source (replayable() == false) -- known length here, but the same holds for
        // an unknown one -- goes through uploadOneShot's paced-drain loop, which has no retry at
        // all (the source cannot be re-read to resume from a resynced offset): a failed PATCH
        // fails the upload immediately, with no HEAD resync and no further PATCH attempt.
        client.close();
        client = TusClient.create(vertx,
                TusClientOptions.builder(server.url()).retryBackoff(Duration.ofMillis(10)).build());
        enqueueOptions("creation");
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(ScriptedTusServer.Canned.of(500, Map.of("Tus-Resumable", "1.0.0")));
        assertThrows(TusServerErrorException.class, () ->
                client.upload(TusUploadRequest.builder(
                        UploadSource.oneShot(Multi.createFrom().item(Buffer.buffer("hello world")), 11))
                        .chunkSize(4).build()).await().atMost(TIMEOUT));
        assertEquals(3, server.recorded().size(), "no retry: OPTIONS, POST, one failing PATCH, nothing more");
    }

    @Test
    void checksumHeaderCarriesTheChunkDigest() throws Exception {
        enqueueOptions("creation,checksum");                       // helper also sets Tus-Checksum-Algorithm: sha1
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "11")));
        client.upload(TusUploadRequest.builder(sourceOf("hello world"))
                .checksumAlgorithm("sha1").build()).await().atMost(TIMEOUT);
        String expected = "sha1 " + Base64.getEncoder().encodeToString(
                MessageDigest.getInstance("SHA-1").digest("hello world".getBytes()));
        assertEquals(expected, server.recorded().get(2).headers().get("Upload-Checksum"));
    }

    @Test
    void checksumAgainstAnUnknownLengthSourceFailsFastInsteadOfSilentlyDroppingIt() {
        // A source can be replayable() (the guard that already exists) yet still report an
        // unknown length -- e.g. a custom SPI source streaming from somewhere that only learns
        // its own length once exhausted. That combination used to sail past the replayable()
        // check and route into uploadDeferLength, which never sends Upload-Checksum at all: the
        // checksum silently vanished instead of failing. No request should go out at all.
        UploadSource unknownLengthReplayable = new UploadSource() {
            @Override
            public long length() {
                return -1;
            }

            @Override
            public Multi<Buffer> slice(long fromOffset) {
                return Multi.createFrom().item(Buffer.buffer("hello world"));
            }
        };
        var failure = assertThrows(TusClientException.class, () ->
                client.upload(TusUploadRequest.builder(unknownLengthReplayable)
                        .checksumAlgorithm("sha1").build()));
        assertTrue(failure.getMessage().toLowerCase().contains("length"),
                "message should name the known-length conflict: " + failure.getMessage());
        assertEquals(0, server.recorded().size(), "no request should go out at all");
    }

    @Test
    void checksumAgainstServerWithoutTheExtensionIsRefused() {
        enqueueOptions("creation");                                // no checksum advertised
        var failure = assertThrows(TusCapabilityException.class, () ->
                client.upload(TusUploadRequest.builder(sourceOf("hello world"))
                        .checksumAlgorithm("sha1").build()).await().atMost(TIMEOUT));
        assertEquals("checksum", failure.missingExtension());
    }

    @Test
    void mismatch460RetriesTheChunk() {
        enqueueOptions("creation,checksum");
        server.enqueue(ScriptedTusServer.Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(ScriptedTusServer.Canned.of(460, Map.of("Tus-Resumable", "1.0.0")));
        server.enqueue(ScriptedTusServer.Canned.of(200, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "0")));
        server.enqueue(ScriptedTusServer.Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "11")));
        var result = client.upload(TusUploadRequest.builder(sourceOf("hello world"))
                .checksumAlgorithm("sha1").build()).await().atMost(TIMEOUT);
        assertEquals(11, result.bytesUploaded());
    }

    @Test
    void oneShotWithUnknownLengthDeclaresItInAFinalEmptyPatch() {
        enqueueOptions("creation,creation-defer-length");
        server.enqueue(Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "11")));
        server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "11")));
        var result = client.upload(TusUploadRequest.builder(
                UploadSource.oneShot(Multi.createFrom().item(Buffer.buffer("hello world")), -1)).build())
                .await().atMost(TIMEOUT);
        assertEquals(11, result.bytesUploaded());
        var create = server.recorded().get(1);
        assertEquals("1", create.headers().get("Upload-Defer-Length"));
        assertNull(create.headers().get("Upload-Length"));
        var last = server.recorded().getLast();                    // the declaring PATCH
        assertEquals("PATCH", last.method());
        assertEquals("11", last.headers().get("Upload-Length"));
        assertEquals(0, last.body().length());
    }

    @Test
    void oneShotRemainderLargerThanChunkSizeIsReChunkedBeforeDeclaring() {
        // The whole body arrives as a SINGLE Buffer -- the natural shape for a one-shot source
        // that already has all its bytes in hand -- sized at 2.5x the chunk size (10 bytes over
        // a chunk size of 4). flushRemainderThenDeclare must not ship that remainder as one
        // oversized PATCH just because it all arrived in a single upstream item; it has to drain
        // it in chunkSize-bounded pieces like every other chunk, only then declare the length.
        enqueueOptions("creation,creation-defer-length");
        server.enqueue(Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "4")));
        server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "8")));
        server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "10")));
        server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "10")));

        var result = client.upload(TusUploadRequest.builder(
                UploadSource.oneShot(Multi.createFrom().item(Buffer.buffer("0123456789")), -1))
                .chunkSize(4).build())
                .await().atMost(TIMEOUT);

        assertEquals(10, result.bytesUploaded());

        var patches = server.recorded().stream().filter(r -> r.method().equals("PATCH")).toList();
        assertEquals(4, patches.size(), "three data chunks (4, 4, 2) plus the declaring PATCH");
        for (var patch : patches.subList(0, patches.size() - 1)) {
            assertTrue(patch.body().length() <= 4,
                    "every data PATCH must stay within the chunk size, got " + patch.body().length());
        }
        var declaring = patches.getLast();
        assertEquals("10", declaring.headers().get("Upload-Length"));
        assertEquals(0, declaring.body().length());
    }

    @Test
    void oneShotDeferLengthFailureCancelsTheUpstreamSource() {
        // Two items, chunkSize == the first item's length: the first item alone satisfies a full
        // chunk, so per uploadDeferLength's own pacing the second item is never requested until that
        // chunk's PATCH succeeds -- the subscription is still genuinely open (not naturally
        // completed) when the scripted 500 arrives, so this actually exercises the cancel path
        // rather than racing a source that would complete on its own regardless.
        enqueueOptions("creation,creation-defer-length");
        server.enqueue(Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(Canned.of(500, Map.of("Tus-Resumable", "1.0.0")));           // the data PATCH dies
        var cancelled = new AtomicBoolean(false);
        var data = Multi.createFrom().items(Buffer.buffer("abcd"), Buffer.buffer("efgh"))
                .onCancellation().invoke(() -> cancelled.set(true));
        assertThrows(TusServerErrorException.class, () ->
                client.upload(TusUploadRequest.builder(UploadSource.oneShot(data, -1)).chunkSize(4).build())
                        .await().atMost(TIMEOUT));
        assertTrue(cancelled.get());
    }

    @Test
    void cancellingAOneShotUploadStopsPatchingAndCancelsTheSource() throws InterruptedException {
        // An on-demand, never-ending source: each request(1) yields one more 4-byte item, so the
        // paced drain would keep PATCHing forever. The upload is cancelled from inside onProgress,
        // i.e. right after the first PATCH succeeds and before the drain asks the source for more.
        // A cancelled upload must not issue another PATCH, and must cancel the source subscription.
        enqueueOptions("creation,creation-defer-length");
        server.enqueue(Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        for (int i = 1; i <= 5; i++) {
            server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", Integer.toString(4 * i))));
        }
        var sourceCancelled = new AtomicBoolean(false);
        Multi<Buffer> data = Multi.createBy().repeating().supplier(() -> Buffer.buffer("abcd")).indefinitely()
                .onCancellation().invoke(() -> sourceCancelled.set(true));
        var cancellable = new java.util.concurrent.atomic.AtomicReference<io.smallrye.mutiny.subscription.Cancellable>();
        var firstPatchDone = new java.util.concurrent.CountDownLatch(1);
        var upload = client.upload(TusUploadRequest.builder(UploadSource.oneShot(data, -1)).chunkSize(4)
                .onProgress(p -> {
                    cancellable.get().cancel();
                    firstPatchDone.countDown();
                }).build());
        cancellable.set(upload.subscribe().with(item -> { }, failure -> { }));
        assertTrue(firstPatchDone.await(5, java.util.concurrent.TimeUnit.SECONDS));
        Thread.sleep(300);
        assertEquals(1, server.recorded().stream().filter(r -> r.method().equals("PATCH")).count(),
                "no PATCH may go out after the upload was cancelled");
        assertTrue(sourceCancelled.get(), "cancelling the upload must cancel the source subscription");
    }

    @Test
    void oneShotSourceWithKnownLengthLargerThanOneChunkCompletes() {
        // A one-shot (non-replayable) source whose length IS known up front -- unlike the
        // defer-length one-shot tests above -- must still be chunkable past the first PATCH.
        // Before the fix this routed through uploadRange/uploadChunks, which re-slices the
        // source at each new offset; OneShotUploadSource.slice(offset > 0) always throws, so the
        // upload died after chunk 1. 10 bytes over a 4-byte chunk size is 2.5 chunks.
        enqueueOptions("creation");
        server.enqueue(Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/u1")));
        server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "4")));
        server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "8")));
        server.enqueue(Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "10")));

        var result = client.upload(TusUploadRequest.builder(
                UploadSource.oneShot(Multi.createFrom().item(Buffer.buffer("0123456789")), 10))
                .chunkSize(4).build())
                .await().atMost(TIMEOUT);

        assertEquals(10, result.bytesUploaded());
        var create = server.recorded().get(1);
        assertEquals("10", create.headers().get("Upload-Length"),
                "known-length one-shot sources create with Upload-Length, not defer-length");
        assertNull(create.headers().get("Upload-Defer-Length"));

        var patches = server.recorded().stream().filter(r -> r.method().equals("PATCH")).toList();
        assertEquals(3, patches.size(), "3 data chunks (4, 4, 2), no trailing declaring PATCH");
        for (var patch : patches) {
            assertTrue(patch.body().length() <= 4,
                    "every PATCH must stay within the chunk size, got " + patch.body().length());
        }
    }

    @Test
    void routedResponsesTakePriorityOverTheGlobalQueueAndStayPerPathFifo() {
        // Fixture self-test: route()'d responses are consumed before the global queue, keyed
        // per-(method, path), and stay FIFO within that key.
        server.route("PATCH", "/tus/a", Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "1")));
        server.route("PATCH", "/tus/b", Canned.of(204, Map.of("Tus-Resumable", "1.0.0", "Upload-Offset", "2")));
        server.enqueue(Canned.of(599, Map.of()));   // would answer first if route() didn't take priority

        var httpClient = io.vertx.mutiny.core.Vertx.newInstance(vertx).createHttpClient();
        var respB = httpClient.request(new io.vertx.core.http.RequestOptions()
                        .setMethod(io.vertx.core.http.HttpMethod.PATCH).setAbsoluteURI(server.url() + "/b"))
                .flatMap(req -> req.send()).await().atMost(TIMEOUT);
        assertEquals(204, respB.statusCode());
        assertEquals("2", respB.getHeader("Upload-Offset"));

        var respA = httpClient.request(new io.vertx.core.http.RequestOptions()
                        .setMethod(io.vertx.core.http.HttpMethod.PATCH).setAbsoluteURI(server.url() + "/a"))
                .flatMap(req -> req.send()).await().atMost(TIMEOUT);
        assertEquals(204, respA.statusCode());
        assertEquals("1", respA.getHeader("Upload-Offset"));
        httpClient.close().await().atMost(TIMEOUT);
    }

    @Test
    void parallelismSplitsIntoPartialsAndConcatenates() {
        enqueueOptions("creation,concatenation");
        // 3 partial creates, 3 partial PATCHes, 1 final concat — order of PATCHes may interleave,
        // so the fixture routes by path: enqueue keyed responses
        server.route("POST", "/tus", Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/p1")),
                                     Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/p2")),
                                     Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/p3")),
                                     Canned.of(201, Map.of("Tus-Resumable", "1.0.0", "Location", "/tus/fin")));
        // Which range lands on which partial depends on arrival order, so each PATCH answer
        // acknowledges the bytes that PATCH carried.
        for (String partial : List.of("/tus/p1", "/tus/p2", "/tus/p3")) {
            server.handle("PATCH", partial, r -> Canned.of(204, Map.of("Tus-Resumable", "1.0.0",
                    "Upload-Offset", String.valueOf(r.body().length()))));
        }
        var result = client.upload(TusUploadRequest.builder(sourceOf("hello world"))   // 11 bytes / 3
                .parallelism(3).build()).await().atMost(TIMEOUT);
        assertEquals(11, result.bytesUploaded());

        // 4 POSTs total (3 partials + 1 final), exactly one PATCH per partial.
        var posts = server.recorded().stream().filter(r -> r.method().equals("POST")).toList();
        assertEquals(4, posts.size());
        var patches = server.recorded().stream().filter(r -> r.method().equals("PATCH")).toList();
        assertEquals(3, patches.size());
        assertEquals(3, patches.stream().map(ScriptedTusServer.Recorded::path).distinct().count(),
                "expected exactly one PATCH per distinct partial path");

        var finalCreate = posts.stream()
                .filter(r -> r.headers().contains("Upload-Concat") && r.headers().get("Upload-Concat").startsWith("final"))
                .findFirst().orElseThrow();

        // Arrival-order independent: don't assume which named route slot (p1/p2/p3) a given range's
        // POST landed on -- concurrent creates can interleave under CI jitter. Instead, recover the
        // binding property directly: each partial's own PATCH body tells us which byte range it
        // carried ("hello world" split 4/4/3 -> "hell", "o wo", "rld"), so map content to URL and
        // assert the final Upload-Concat lists the URLs in that content (i.e. true range) order.
        // server.url() is "http://host:port/tus"; each recorded partial path is already
        // "/tus/pN", and that's exactly what TusProtocolClient.resolveLocation resolves an absolute
        // Location like "/tus/p1" to against the target URL -- so the partial's real upload URL is
        // hostRoot + path, not server.url() + path (which would double up the "/tus" segment).
        String hostRoot = server.url().substring(0, server.url().length() - "/tus".length());
        Map<String, String> contentByPath = patches.stream()
                .collect(java.util.stream.Collectors.toMap(ScriptedTusServer.Recorded::path,
                        r -> r.body().toString(StandardCharsets.UTF_8)));
        String p1Url = hostRoot + patches.stream().filter(r -> contentByPath.get(r.path()).equals("hell"))
                .findFirst().orElseThrow().path();
        String p2Url = hostRoot + patches.stream().filter(r -> contentByPath.get(r.path()).equals("o wo"))
                .findFirst().orElseThrow().path();
        String p3Url = hostRoot + patches.stream().filter(r -> contentByPath.get(r.path()).equals("rld"))
                .findFirst().orElseThrow().path();
        assertEquals("final;" + p1Url + " " + p2Url + " " + p3Url, finalCreate.headers().get("Upload-Concat"));
    }

    @Test
    void parallelismRequiresConcatenationAndAReplayableKnownLengthSource() {
        enqueueOptions("creation");                                // no concatenation
        var failure = assertThrows(TusCapabilityException.class, () ->
                client.upload(TusUploadRequest.builder(sourceOf("hello world"))
                        .parallelism(2).build()).await().atMost(TIMEOUT));
        assertEquals("concatenation", failure.missingExtension());
    }
}
