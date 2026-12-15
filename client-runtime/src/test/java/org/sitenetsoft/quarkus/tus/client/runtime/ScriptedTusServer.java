package org.sitenetsoft.quarkus.tus.client.runtime;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpServer;

/**
 * In-process Vert.x HttpServer for tests: enqueue canned responses, capture what the client
 * actually sent.
 */
final class ScriptedTusServer implements AutoCloseable {

    record Recorded(String method, String path, MultiMap headers, Buffer body) {
    }

    record Canned(int status, Map<String, String> headers, Buffer body) {
        static Canned of(int status, Map<String, String> headers) {
            return new Canned(status, headers, Buffer.buffer());
        }
    }

    private final Vertx vertx;
    private final ConcurrentLinkedDeque<Canned> responses = new ConcurrentLinkedDeque<>();
    private final Map<String, ConcurrentLinkedDeque<Canned>> routed = new ConcurrentHashMap<>();
    private final Map<String, Function<Recorded, Canned>> handlers = new ConcurrentHashMap<>();
    private final List<Recorded> recorded = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private int port;

    ScriptedTusServer(Vertx vertx) {
        this.vertx = vertx;
    }

    void enqueue(Canned response) {
        responses.addLast(response);
    }

    /**
     * Scripts a per-{@code (method, path)} FIFO of responses, consulted before the global queue.
     * Needed whenever several requests of the same method race concurrently (e.g. parallel partial
     * PATCHes) so the global FIFO can't tell them apart by arrival order alone: routing by exact path
     * pins each request's response regardless of interleaving.
     */
    void route(String method, String path, Canned... responses) {
        routed.computeIfAbsent(routeKey(method, path), ignored -> new ConcurrentLinkedDeque<>())
                .addAll(List.of(responses));
    }

    /**
     * Answers every {@code (method, path)} request with a response computed from the request,
     * consulted after the scripted FIFOs. Needed when the right answer depends on what the
     * client sent rather than on arrival order.
     */
    void handle(String method, String path, Function<Recorded, Canned> handler) {
        handlers.put(routeKey(method, path), handler);
    }

    private static String routeKey(String method, String path) {
        return method + " " + path;
    }

    List<Recorded> recorded() {
        return recorded;
    }

    String url() {
        return "http://localhost:" + port + "/tus";
    }

    void start() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        server = vertx.createHttpServer().requestHandler(req -> req.bodyHandler(body -> {
            Recorded request = new Recorded(req.method().name(), req.path(),
                    MultiMap.caseInsensitiveMultiMap().addAll(req.headers()), body.copy());
            recorded.add(request);
            String key = routeKey(req.method().name(), req.path());
            ConcurrentLinkedDeque<Canned> perPath = routed.get(key);
            Canned canned = perPath != null ? perPath.pollFirst() : null;
            if (canned == null) {
                canned = responses.pollFirst();
            }
            if (canned == null && handlers.containsKey(key)) {
                canned = handlers.get(key).apply(request);
            }
            if (canned == null) {
                req.response().setStatusCode(599).end();
                return;
            }
            var response = req.response().setStatusCode(canned.status());
            canned.headers().forEach(response::putHeader);
            response.end(canned.body());
        }));
        server.listen(0, "localhost").onComplete(ar -> {
            if (ar.succeeded()) {
                port = ar.result().actualPort();
            }
            latch.countDown();
        });
        if (!latch.await(10, TimeUnit.SECONDS)) {
            throw new IllegalStateException("ScriptedTusServer failed to start in time");
        }
        if (server.actualPort() == 0) {
            throw new IllegalStateException("ScriptedTusServer failed to bind");
        }
    }

    @Override
    public void close() {
        if (server == null) {
            return;
        }
        CountDownLatch latch = new CountDownLatch(1);
        server.close().onComplete(ar -> latch.countDown());
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
