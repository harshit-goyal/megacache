package io.megacache.featurecheck;

import io.megacache.MegaCacheClient;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Starts one real MegaCache server as a child process on free local ports. */
final class ServerProcess implements AutoCloseable {
    static final class HttpResult {
        final int status;
        final String body;
        HttpResult(int status, String body) { this.status = status; this.body = body; }
        Map<String, Object> json() { return Json.object(body); }
        @Override public String toString() { return status + " " + body; }
    }

    final int respPort;
    final int httpPort;
    private final Process process;
    private final Path log;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    ServerProcess(Path repoRoot, Path workDirectory, String name, Map<String, String> settings)
        throws IOException, InterruptedException {
        respPort = freePort();
        httpPort = freePort();
        log = workDirectory.resolve(name + "-server.log");
        String python = System.getenv().getOrDefault("MEGACACHE_PYTHON", "python3");
        ProcessBuilder builder = new ProcessBuilder(python, "-m", "megacache", "serve");
        Map<String, String> environment = builder.environment();
        environment.keySet().removeIf(key -> key.startsWith("MEGACACHE_"));
        environment.put("PYTHONPATH", repoRoot.resolve("src").toString());
        environment.put("PYTHONUNBUFFERED", "1");
        environment.put("MEGACACHE_HOST", "127.0.0.1");
        environment.put("MEGACACHE_PORT", Integer.toString(httpPort));
        environment.put("MEGACACHE_RESP_HOST", "127.0.0.1");
        environment.put("MEGACACHE_RESP_PORT", Integer.toString(respPort));
        environment.put("MEGACACHE_LOG_FORMAT", "text");
        environment.put("MEGACACHE_SHUTDOWN_GRACE_SECONDS", "1");
        environment.putAll(settings);
        builder.directory(workDirectory.toFile());
        builder.redirectErrorStream(true);
        builder.redirectOutput(log.toFile());
        process = builder.start();
        awaitReady();
    }

    private void awaitReady() throws IOException, InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            if (!process.isAlive()) break;
            try {
                if (get("/healthz", null, null).status == 200) return;
            } catch (IOException notYet) {
                Thread.sleep(100);
            }
        }
        close();
        throw new IOException("MegaCache server did not start. Log:\n" + logTail());
    }

    String logTail() throws IOException {
        List<String> lines = Files.readAllLines(log, StandardCharsets.UTF_8);
        return String.join("\n", lines.subList(Math.max(0, lines.size() - 25), lines.size()));
    }

    /** A new RESP connection; credentials may be null on an open server. */
    MegaCacheClient client(String username, String password) {
        MegaCacheClient.Options options = new MegaCacheClient.Options();
        options.port = respPort;
        options.username = username;
        options.password = password;
        options.invalidationPoll = Duration.ZERO;
        return new MegaCacheClient(options);
    }

    MegaCacheClient client() { return client(null, null); }

    HttpResult get(String path, String username, String password) throws IOException, InterruptedException {
        return send("GET", path, null, username, password);
    }

    HttpResult send(String method, String path, String body, String username, String password, String... headers)
        throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + httpPort + path))
            .timeout(Duration.ofSeconds(10))
            .method(method, body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        if (body != null) request.header("Content-Type", "application/json");
        if (username != null) {
            String credentials = Base64.getEncoder()
                .encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
            request.header("Authorization", "Basic " + credentials);
        }
        for (int index = 0; index + 1 < headers.length; index += 2) {
            request.header(headers[index], headers[index + 1]);
        }
        HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        return new HttpResult(response.statusCode(), response.body());
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    @Override public void close() {
        process.destroy();
        try {
            if (!process.waitFor(5, TimeUnit.SECONDS)) process.destroyForcibly();
        } catch (InterruptedException interrupted) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
        }
    }
}
