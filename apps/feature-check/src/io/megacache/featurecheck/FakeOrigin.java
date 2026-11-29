package io.megacache.featurecheck;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The "database-backed API" that MegaCache reads through. It counts requests
 * per path so checks can prove how often the cache really contacted it.
 *
 * Path behavior:
 *   /v1/missing/...  always 404
 *   /v1/slow/...     200 after 300 ms
 *   /retry/...       500 for the first two requests to a path, then 200
 *   any other path   200, or 500 while the path is marked failing
 */
final class FakeOrigin implements AutoCloseable {
    private final HttpServer server;
    private final Map<String, AtomicInteger> hits = new ConcurrentHashMap<>();
    private final Map<String, String> traceparents = new ConcurrentHashMap<>();
    private final Set<String> failing = ConcurrentHashMap.newKeySet();

    FakeOrigin() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 64);
        server.setExecutor(Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable, "fake-origin");
            thread.setDaemon(true);
            return thread;
        }));
        server.createContext("/", this::handle);
        server.start();
    }

    int port() { return server.getAddress().getPort(); }

    int hits(String path) {
        AtomicInteger count = hits.get(path);
        return count == null ? 0 : count.get();
    }

    String traceparent(String path) { return traceparents.get(path); }

    void fail(String path) { failing.add(path); }

    void recover(String path) { failing.remove(path); }

    private void handle(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        int hit = hits.computeIfAbsent(path, ignored -> new AtomicInteger()).incrementAndGet();
        String traceparent = exchange.getRequestHeaders().getFirst("traceparent");
        if (traceparent != null) traceparents.put(path, traceparent);

        int status = 200;
        if (path.startsWith("/v1/missing/")) status = 404;
        else if (path.startsWith("/retry/") && hit <= 2) status = 500;
        else if (failing.contains(path)) status = 500;
        if (path.startsWith("/v1/slow/")) {
            try {
                Thread.sleep(300);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        byte[] body = ("{\"path\":" + Json.quote(path) + ",\"version\":" + hit + "}")
            .getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
    }

    @Override public void close() { server.stop(0); }
}
