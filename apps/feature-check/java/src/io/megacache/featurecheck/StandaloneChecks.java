package io.megacache.featurecheck;

import static io.megacache.featurecheck.Report.eventually;
import static io.megacache.featurecheck.Report.expect;
import static io.megacache.featurecheck.Report.expectEquals;

import io.megacache.MegaCacheClient;
import io.megacache.MegaCacheClient.CachePolicy;
import io.megacache.MegaCacheClient.CachedValue;
import io.megacache.MegaCacheClient.CommandException;
import io.megacache.MegaCacheClient.LeaseResult;
import io.megacache.featurecheck.ServerProcess.HttpResult;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Checks against one open (no authentication) server: core cache commands,
 * freshness windows, leases, tags, read-through origins, freshness events,
 * the HTTP API, the in-process cluster, and cache intelligence.
 */
final class StandaloneChecks {
    private static final int MAX_ENTRIES = 200;
    private static final int MAX_ENTRY_BYTES = 8192;
    private static final String HOOK_SECRET = "feature-check-webhook-secret-0123456789";
    private static final String TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    private final Report report;
    private final ServerProcess server;
    private final FakeOrigin origin;

    private StandaloneChecks(Report report, ServerProcess server, FakeOrigin origin) {
        this.report = report;
        this.server = server;
        this.origin = origin;
    }

    static void run(Report report, Path repoRoot, Path workDirectory) throws Exception {
        try (FakeOrigin origin = new FakeOrigin()) {
            Path origins = workDirectory.resolve("origins.json");
            Path events = workDirectory.resolve("events.json");
            Files.writeString(origins, originsDocument(origin.port()));
            Files.writeString(events, eventsDocument());

            Map<String, String> settings = new HashMap<>();
            settings.put("MEGACACHE_MAX_ENTRIES", Integer.toString(MAX_ENTRIES));
            settings.put("MEGACACHE_MAX_ENTRY_BYTES", Integer.toString(MAX_ENTRY_BYTES));
            settings.put("MEGACACHE_LEASE_SECONDS", "2");
            settings.put("MEGACACHE_CLUSTER_NODES", "node-a,node-b,node-c");
            settings.put("MEGACACHE_NODE_ID", "node-a");
            settings.put("MEGACACHE_REPLICA_COUNT", "3");
            settings.put("MEGACACHE_ORIGINS_FILE", origins.toString());
            settings.put("MEGACACHE_EVENTS_FILE", events.toString());
            settings.put("MEGACACHE_EVENT_STATE_FILE", workDirectory.resolve("events-state.json").toString());
            settings.put("MEGACACHE_HOOK_SECRET", HOOK_SECRET);
            settings.put("MEGACACHE_INTELLIGENCE_ENABLED", "true");
            settings.put("MEGACACHE_INTELLIGENCE_STATE_FILE",
                workDirectory.resolve("intelligence-state.json").toString());

            try (ServerProcess server = new ServerProcess(repoRoot, workDirectory, "standalone", settings)) {
                StandaloneChecks checks = new StandaloneChecks(report, server, origin);
                checks.coreCommands();
                checks.capacityLimits();
                checks.freshAndStaleWindows();
                checks.refreshLeases();
                checks.tagInvalidation();
                checks.sdkLoadThrough();
                checks.originReadThrough();
                checks.originResilience();
                checks.originRequestPolicy();
                checks.freshnessEvents();
                checks.httpApi();
                checks.clusterAndOperations();
                checks.connectionBurst();
                checks.intelligence();
            }
        }
    }

    // ---------------------------------------------------------------- core

    private void coreCommands() {
        report.section("Core cache commands (RESP2)");
        report.check("PING answers PONG", () -> {
            try (MegaCacheClient client = server.client()) {
                expectEquals("PONG", client.ping(), "PING");
            }
        });
        report.check("SET then GET returns the value; overwrite replaces it", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("core:a", bytes("one"), null);
                expectEquals("one", text(client.get("core:a")), "first value");
                client.set("core:a", bytes("two"), null);
                expectEquals("two", text(client.get("core:a")), "overwritten value");
            }
        });
        report.check("GET of a missing key returns nil", () -> {
            try (MegaCacheClient client = server.client()) {
                expect(client.get("core:never-written") == null, "expected nil for a missing key");
            }
        });
        report.check("values are binary safe", () -> {
            try (MegaCacheClient client = server.client()) {
                byte[] value = new byte[256];
                for (int index = 0; index < value.length; index++) value[index] = (byte) index;
                client.set("core:binary", value, null);
                expect(Arrays.equals(value, client.get("core:binary")), "binary value changed in the round trip");
            }
        });
        report.check("DEL and EXISTS count keys", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("core:d1", bytes("x"), null);
                client.set("core:d2", bytes("x"), null);
                expectEquals(2L, client.exists("core:d1", "core:d2", "core:d-missing"), "EXISTS");
                expectEquals(2L, client.delete("core:d1", "core:d2", "core:d-missing"), "DEL");
                expectEquals(0L, client.exists("core:d1", "core:d2"), "EXISTS after DEL");
            }
        });
        report.check("MSET then MGET keeps request order and nil for missing", () -> {
            try (MegaCacheClient client = server.client()) {
                Map<String, byte[]> values = new LinkedHashMap<>();
                values.put("core:m1", bytes("v1"));
                values.put("core:m2", bytes("v2"));
                client.mset(values);
                List<byte[]> found = client.mget(Arrays.asList("core:m2", "core:m-missing", "core:m1"));
                expectEquals("v2", text(found.get(0)), "first");
                expect(found.get(1) == null, "missing key should be nil");
                expectEquals("v1", text(found.get(2)), "third");
            }
        });
        report.check("TTL is -1 for persistent, -2 for absent, positive after SET EX", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("core:persistent", bytes("x"), null);
                expectEquals(-1L, client.ttl("core:persistent"), "persistent TTL");
                expectEquals(-2L, client.ttl("core:ttl-missing"), "absent TTL");
                client.set("core:expiring", bytes("x"), Duration.ofSeconds(100));
                long ttl = client.ttl("core:expiring");
                expect(ttl > 90 && ttl <= 100, "TTL after SET EX 100 was " + ttl);
            }
        });
        report.check("EXPIRE sets a deadline on an existing key only", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("core:expire", bytes("x"), null);
                expect(client.expire("core:expire", Duration.ofSeconds(50)), "EXPIRE on an existing key");
                long ttl = client.ttl("core:expire");
                expect(ttl > 40 && ttl <= 50, "TTL after EXPIRE 50 was " + ttl);
                expect(!client.expire("core:expire-missing", Duration.ofSeconds(50)), "EXPIRE on a missing key");
            }
        });
        report.check("a key with SET EX 1 is gone after it expires", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("core:short", bytes("x"), Duration.ofSeconds(1));
                expectEquals("x", text(client.get("core:short")), "before expiry");
                Thread.sleep(1300);
                expect(client.get("core:short") == null, "value still readable after its TTL");
                expectEquals(-2L, client.ttl("core:short"), "TTL after expiry");
            }
        });
        report.check("DBSIZE counts entries and FLUSHDB empties the cache", () -> {
            try (MegaCacheClient client = server.client()) {
                client.command("FLUSHDB");
                expectEquals(0L, client.command("DBSIZE"), "DBSIZE after FLUSHDB");
                client.set("core:s1", bytes("x"), null);
                client.set("core:s2", bytes("x"), null);
                expectEquals(2L, client.command("DBSIZE"), "DBSIZE after two writes");
            }
        });
        report.check("pipelined commands are answered in order", () -> {
            try (Socket socket = new Socket("127.0.0.1", server.respPort)) {
                socket.setSoTimeout(5000);
                String pipeline = resp("SET", "core:pipe", "v") + resp("GET", "core:pipe") + resp("DEL", "core:pipe");
                socket.getOutputStream().write(bytes(pipeline));
                socket.getOutputStream().flush();
                String expected = "+OK\r\n$1\r\nv\r\n:1\r\n";
                expectEquals(expected, readExactly(socket.getInputStream(), expected.length()), "pipeline replies");
            }
        });
        report.check("ECHO, SELECT 0 and INFO work; an unsupported command is a typed error", () -> {
            try (MegaCacheClient client = server.client()) {
                expectEquals("hello", text(client.command("ECHO", "hello")), "ECHO");
                expectEquals("OK", text(client.command("SELECT", "0")), "SELECT 0");
                expect(text(client.command("INFO")).contains("megacache"), "INFO should mention megacache");
                expectCommandError(() -> client.command("LPUSH", "core:list", "x"));
                expectEquals("PONG", client.ping(), "connection still usable after an error");
            }
        });
    }

    private void connectionBurst() {
        report.section("Connection handling");
        report.check("60 clients connecting at the same moment are all served", () -> {
            int callers = 60;
            ExecutorService pool = Executors.newFixedThreadPool(callers);
            try {
                CountDownLatch start = new CountDownLatch(1);
                List<Future<String>> results = new ArrayList<>();
                for (int index = 0; index < callers; index++) {
                    results.add(pool.submit(() -> {
                        start.await();
                        try (MegaCacheClient client = server.client()) {
                            return client.ping();
                        }
                    }));
                }
                start.countDown();
                int refused = 0;
                String firstError = null;
                for (Future<String> result : results) {
                    try {
                        result.get();
                    } catch (Exception error) {
                        refused++;
                        if (firstError == null) firstError = String.valueOf(error.getCause());
                    }
                }
                expect(refused == 0, refused + " of " + callers + " connections failed; first error: " + firstError);
            } finally {
                pool.shutdownNow();
            }
        });
    }

    private void capacityLimits() {
        report.section("Bounded memory");
        report.check("an entry above the per-entry byte limit is rejected", () -> {
            try (MegaCacheClient client = server.client()) {
                expectCommandError(() -> client.set("cap:huge", new byte[MAX_ENTRY_BYTES * 2], null));
                expect(client.get("cap:huge") == null, "rejected entry must not be stored");
            }
        });
        report.check("LRU eviction keeps the entry count at the limit and keeps recently read keys", () -> {
            try (MegaCacheClient client = server.client()) {
                client.command("FLUSHDB");
                for (int index = 0; index < MAX_ENTRIES; index++) client.set("cap:k" + index, bytes("v"), null);
                expectEquals((long) MAX_ENTRIES, client.command("DBSIZE"), "DBSIZE at the limit");
                expectEquals("v", text(client.get("cap:k0")), "touch the oldest key");
                for (int index = 0; index < 50; index++) client.set("cap:extra" + index, bytes("v"), null);
                expectEquals((long) MAX_ENTRIES, client.command("DBSIZE"), "DBSIZE after 50 more writes");
                expect(client.get("cap:k0") != null, "recently read key was evicted");
                expect(client.get("cap:k1") == null, "least recently used key was not evicted");
                expect(client.get("cap:extra49") != null, "newest key is missing");
                client.command("FLUSHDB");
            }
        });
    }

    // ----------------------------------------------------------- freshness

    private void freshAndStaleWindows() {
        report.section("Fresh and stale windows");
        report.check("an entry moves fresh -> stale -> miss as its windows pass", () -> {
            try (MegaCacheClient client = server.client()) {
                client.put("fresh:a", bytes("v1"), policy(1, 2), null);
                LeaseResult fresh = client.lease("fresh:a");
                expectEquals("fresh", fresh.state, "state inside TTL");
                expectEquals("v1", text(fresh.value), "fresh value");
                expect(fresh.expiresIn.toMillis() > 0 && fresh.expiresIn.toMillis() <= 1000,
                    "fresh window reported as " + fresh.expiresIn);

                Thread.sleep(1200);
                HttpResult http = server.get("/v1/cache/fresh%3Aa", null, null);
                expectEquals(200, http.status, "HTTP status while stale");
                expectEquals("stale", http.json().get("state"), "HTTP state after TTL");
                expectEquals("v1", text(client.get("fresh:a")), "GET while stale");

                Thread.sleep(2000);
                expect(client.get("fresh:a") == null, "value survived past its stale window");
                expectEquals(404, server.get("/v1/cache/fresh%3Aa", null, null).status, "HTTP status after stale window");
            }
        });
        report.check("a stale read hands one caller a refresh lease; others keep getting stale", () -> {
            try (MegaCacheClient first = server.client(); MegaCacheClient second = server.client()) {
                first.put("fresh:b", bytes("old"), policy(1, 30), null);
                Thread.sleep(1200);
                LeaseResult owner = first.lease("fresh:b");
                expectEquals("stale_lease", owner.state, "first stale reader");
                expectEquals("old", text(owner.value), "stale value for the lease owner");
                expect(owner.leaseToken != null, "lease owner should get a token");
                LeaseResult follower = second.lease("fresh:b");
                expectEquals("stale", follower.state, "second stale reader");
                expectEquals("old", text(follower.value), "stale value for the follower");

                first.put("fresh:b", bytes("new"), policy(60, 60), owner.leaseToken);
                LeaseResult refreshed = second.lease("fresh:b");
                expectEquals("fresh", refreshed.state, "state after the refresh write");
                expectEquals("new", text(refreshed.value), "refreshed value");
            }
        });
    }

    private void refreshLeases() {
        report.section("Refresh leases (stampede prevention)");
        report.check("on a miss the first caller gets the lease, the next is told to wait", () -> {
            try (MegaCacheClient first = server.client(); MegaCacheClient second = server.client()) {
                LeaseResult owner = first.lease("lease:a");
                expectEquals("lease", owner.state, "first caller");
                expect(owner.leaseToken != null && !owner.leaseToken.isEmpty(), "lease token missing");
                LeaseResult waiter = second.lease("lease:a");
                expectEquals("loading", waiter.state, "second caller");
                expect(waiter.retryAfter.toMillis() > 0, "loading should include a retry interval");

                first.put("lease:a", bytes("loaded"), policy(60, 60), owner.leaseToken);
                expectEquals("fresh", second.lease("lease:a").state, "after the owner writes");
                expectEquals("loaded", text(second.get("lease:a")), "loaded value");
            }
        });
        report.check("a write with a wrong lease token is rejected and stores nothing", () -> {
            try (MegaCacheClient client = server.client()) {
                LeaseResult owner = client.lease("lease:b");
                expectEquals("lease", owner.state, "first caller");
                expectCommandError(() -> client.put("lease:b", bytes("forged"), policy(60, 60), "not-the-token"));
                expect(client.get("lease:b") == null, "forged write must not be stored");
                client.put("lease:b", bytes("real"), policy(60, 60), owner.leaseToken);
                expectEquals("real", text(client.get("lease:b")), "write with the real token");
            }
        });
        report.check("a lease token can be used for one write only", () -> {
            try (MegaCacheClient client = server.client()) {
                LeaseResult owner = client.lease("lease:c");
                client.put("lease:c", bytes("first"), policy(60, 60), owner.leaseToken);
                expectCommandError(() -> client.put("lease:c", bytes("second"), policy(60, 60), owner.leaseToken));
                expectEquals("first", text(client.get("lease:c")), "value after the rejected reuse");
            }
        });
        report.check("an abandoned lease expires and another caller can take over", () -> {
            try (MegaCacheClient first = server.client(); MegaCacheClient second = server.client()) {
                expectEquals("lease", first.lease("lease:d").state, "first caller");
                expectEquals("loading", second.lease("lease:d").state, "second caller while the lease is live");
                Thread.sleep(2300);
                expectEquals("lease", second.lease("lease:d").state, "second caller after the lease expired");
            }
        });
        report.check("40 concurrent callers on one missing key produce exactly one lease", () -> {
            int callers = 40;
            ExecutorService pool = Executors.newFixedThreadPool(callers);
            try {
                CountDownLatch start = new CountDownLatch(1);
                List<Future<String>> results = new ArrayList<>();
                for (MegaCacheClient client : connected(callers)) {
                    results.add(pool.submit(() -> {
                        try (client) {
                            start.await();
                            return client.lease("lease:stampede").state;
                        }
                    }));
                }
                start.countDown();
                int leases = 0;
                int loading = 0;
                for (Future<String> result : results) {
                    String state = result.get();
                    if ("lease".equals(state)) leases++;
                    else if ("loading".equals(state)) loading++;
                }
                expectEquals(1, leases, "callers that received the lease");
                expectEquals(callers - 1, loading, "callers told to wait");
            } finally {
                pool.shutdownNow();
            }
        });
    }

    private void tagInvalidation() {
        report.section("Tag invalidation");
        report.check("invalidating a tag removes exactly the entries carrying it", () -> {
            try (MegaCacheClient client = server.client()) {
                client.put("tag:p1", bytes("x"), policy(60, 60, "catalog", "product:1"), null);
                client.put("tag:p2", bytes("x"), policy(60, 60, "catalog", "product:2"), null);
                client.put("tag:user", bytes("x"), policy(60, 60, "users"), null);
                client.set("tag:untagged", bytes("x"), null);

                expectEquals(1L, client.invalidate("product:1"), "entries removed by product:1");
                expect(client.get("tag:p1") == null, "tag:p1 should be gone");
                expect(client.get("tag:p2") != null, "tag:p2 should remain");

                expectEquals(1L, client.invalidate("catalog"), "entries removed by catalog");
                expect(client.get("tag:p2") == null, "tag:p2 should be gone");
                expect(client.get("tag:user") != null, "tag:user should remain");
                expect(client.get("tag:untagged") != null, "untagged key should remain");
                expectEquals(0L, client.invalidate("catalog"), "second invalidation of the same tag");
            }
        });
        report.check("several tags in one call remove the union once", () -> {
            try (MegaCacheClient client = server.client()) {
                client.put("tag:u1", bytes("x"), policy(60, 60, "red"), null);
                client.put("tag:u2", bytes("x"), policy(60, 60, "blue"), null);
                client.put("tag:u3", bytes("x"), policy(60, 60, "red", "blue"), null);
                expectEquals(3L, client.invalidate("red", "blue"), "entries removed by red+blue");
            }
        });
        report.check("rewriting an entry replaces its tags", () -> {
            try (MegaCacheClient client = server.client()) {
                client.put("tag:moved", bytes("x"), policy(60, 60, "old-tag"), null);
                client.put("tag:moved", bytes("y"), policy(60, 60, "new-tag"), null);
                expectEquals(0L, client.invalidate("old-tag"), "entries removed by the replaced tag");
                expectEquals("y", text(client.get("tag:moved")), "value after invalidating the old tag");
                expectEquals(1L, client.invalidate("new-tag"), "entries removed by the current tag");
            }
        });
    }

    // ----------------------------------------------------------------- SDK

    private void sdkLoadThrough() {
        report.section("Java SDK getOrLoad");
        report.check("16 threads on one key run the loader once", () -> {
            try (MegaCacheClient client = server.client()) {
                AtomicInteger loads = new AtomicInteger();
                ExecutorService pool = Executors.newFixedThreadPool(16);
                try {
                    List<Future<String>> results = new ArrayList<>();
                    for (int index = 0; index < 16; index++) {
                        results.add(pool.submit(() -> text(client.getOrLoad("sdk:coalesce", () -> {
                            loads.incrementAndGet();
                            sleepQuietly(200);
                            return bytes("loaded");
                        }, policy(60, 60)).value)));
                    }
                    for (Future<String> result : results) expectEquals("loaded", result.get(), "loaded value");
                } finally {
                    pool.shutdownNow();
                }
                expectEquals(1, loads.get(), "loader invocations");
            }
        });
        report.check("a second client reads the stored value without loading", () -> {
            try (MegaCacheClient client = server.client()) {
                AtomicInteger loads = new AtomicInteger();
                CachedValue value = client.getOrLoad("sdk:coalesce", () -> {
                    loads.incrementAndGet();
                    return bytes("reloaded");
                }, policy(60, 60));
                expectEquals("loaded", text(value.value), "value from the server");
                expectEquals(0, loads.get(), "loader invocations");
            }
        });
        report.check("tag invalidation by another client forces the next getOrLoad to reload", () -> {
            try (MegaCacheClient reader = server.client(); MegaCacheClient writer = server.client()) {
                AtomicInteger loads = new AtomicInteger();
                Callable<String> read = () -> text(reader.getOrLoad("sdk:invalidated", () ->
                    bytes("v" + loads.incrementAndGet()), policy(60, 60, "sdk-tag")).value);
                expectEquals("v1", read.call(), "first load");
                expectEquals("v1", read.call(), "served from cache");
                expectEquals(1L, writer.invalidate("sdk-tag"), "entries invalidated");
                expectEquals("v2", read.call(), "value after invalidation");
                expectEquals(2, loads.get(), "loader invocations");
            }
        });
        report.check("a failing loader raises and caches nothing", () -> {
            try (MegaCacheClient client = server.client()) {
                boolean raised = false;
                try {
                    client.getOrLoad("sdk:failing", () -> {
                        throw new IllegalStateException("database down");
                    }, policy(60, 60));
                } catch (IllegalStateException expected) {
                    raised = true;
                }
                expect(raised, "loader failure was swallowed");
                expect(client.get("sdk:failing") == null, "a failed load must not store a value");
                expectEquals("ok", text(client.getOrLoad("sdk:failing", () -> bytes("ok"), policy(60, 60)).value),
                    "next load after a failure");
            }
        });
    }

    // -------------------------------------------------------------- origin

    private void originReadThrough() {
        report.section("Read-through HTTP origins");
        report.check("first fetch contacts the origin, the second is served from cache", () -> {
            try (MegaCacheClient client = server.client()) {
                Map<String, Object> first = fetch(client, "origin:p1", "catalog", "/v1/products/1", false);
                expectEquals("refreshed", first.get("state"), "first fetch state");
                expectEquals(200L, first.get("status_code"), "origin status");
                expect(String.valueOf(first.get("value")).contains("/v1/products/1"), "origin body: " + first);
                Map<String, Object> second = fetch(client, "origin:p1", "catalog", "/v1/products/1", false);
                expectEquals("fresh", second.get("state"), "second fetch state");
                expectEquals(1, origin.hits("/v1/products/1"), "origin requests");
            }
        });
        report.check("REFRESH bypasses the fresh value", () -> {
            try (MegaCacheClient client = server.client()) {
                Map<String, Object> forced = fetch(client, "origin:p1", "catalog", "/v1/products/1", true);
                expectEquals("refreshed", forced.get("state"), "forced fetch state");
                expectEquals(2, origin.hits("/v1/products/1"), "origin requests");
            }
        });
        report.check("30 concurrent fetches of one slow key reach the origin once", () -> {
            int callers = 30;
            ExecutorService pool = Executors.newFixedThreadPool(callers);
            try {
                CountDownLatch start = new CountDownLatch(1);
                List<Future<Object>> results = new ArrayList<>();
                for (MegaCacheClient client : connected(callers)) {
                    results.add(pool.submit(() -> {
                        try (client) {
                            start.await();
                            return fetch(client, "origin:slow", "catalog", "/v1/slow/1", false).get("value");
                        }
                    }));
                }
                start.countDown();
                for (Future<Object> result : results) {
                    expect(String.valueOf(result.get()).contains("\"version\":1"), "caller saw " + result.get());
                }
                expectEquals(1, origin.hits("/v1/slow/1"), "origin requests");
            } finally {
                pool.shutdownNow();
            }
        });
        report.check("a 404 is cached as a negative entry and reads as a miss", () -> {
            try (MegaCacheClient client = server.client()) {
                Map<String, Object> first = fetch(client, "origin:gone", "catalog", "/v1/missing/1", false);
                expectEquals("negative", first.get("state"), "first fetch state");
                expectEquals(404L, first.get("status_code"), "origin status");
                Map<String, Object> second = fetch(client, "origin:gone", "catalog", "/v1/missing/1", false);
                expectEquals("negative", second.get("state"), "second fetch state");
                expectEquals(1, origin.hits("/v1/missing/1"), "origin requests");
                expect(client.get("origin:gone") == null, "a negative entry must look like a miss to GET");
            }
        });
        report.check("an origin value is readable with plain GET and removable by the origin tag", () -> {
            try (MegaCacheClient client = server.client()) {
                fetch(client, "origin:tagged", "catalog", "/v1/products/tagged", false);
                expect(text(client.get("origin:tagged")).contains("/v1/products/tagged"), "plain GET of an origin value");
                expect(client.invalidate("origin:catalog") >= 1, "origin tag should invalidate entries");
                expect(client.get("origin:tagged") == null, "origin entry should be gone");
                expectEquals("refreshed",
                    fetch(client, "origin:tagged", "catalog", "/v1/products/tagged", false).get("state"),
                    "fetch after invalidation");
            }
        });
        report.check("stale-while-revalidate returns stale at once and refreshes in the background", () -> {
            try (MegaCacheClient client = server.client()) {
                expectEquals("refreshed", fetch(client, "origin:swr", "swr", "/swr/1", false).get("state"), "first fetch");
                Thread.sleep(1300);
                Map<String, Object> stale = fetch(client, "origin:swr", "swr", "/swr/1", false);
                expectEquals("stale", stale.get("state"), "fetch after TTL");
                expect(String.valueOf(stale.get("value")).contains("\"version\":1"), "stale value: " + stale);
                expect(eventually(3000, () -> expectEquals(2, origin.hits("/swr/1"), "origin requests")),
                    "background refresh never reached the origin; hits=" + origin.hits("/swr/1"));
                expect(eventually(3000, () -> {
                    Map<String, Object> now = fetch(client, "origin:swr", "swr", "/swr/1", false);
                    expect(String.valueOf(now.get("value")).contains("\"version\":2"), "still old");
                }), "refreshed value never became visible");
            }
        });
        report.check("stale-if-error serves the old value only while the origin fails", () -> {
            try (MegaCacheClient client = server.client()) {
                expectEquals("refreshed", fetch(client, "origin:sie", "sie", "/sie/1", false).get("state"), "first fetch");
                origin.fail("/sie/1");
                Thread.sleep(1300);
                Map<String, Object> stale = fetch(client, "origin:sie", "sie", "/sie/1", false);
                expectEquals("stale_if_error", stale.get("state"), "fetch while the origin fails");
                expect(String.valueOf(stale.get("value")).contains("\"version\":1"), "stale value: " + stale);
                origin.recover("/sie/1");
                Map<String, Object> recovered = fetch(client, "origin:sie", "sie", "/sie/1", false);
                expectEquals("refreshed", recovered.get("state"), "fetch after recovery");
            }
        });
        report.check("traceparent is forwarded to the origin", () -> {
            try (MegaCacheClient client = server.client()) {
                client.fetch("origin:traced", "catalog", "/v1/products/traced", false, TRACEPARENT);
                expectEquals(TRACEPARENT, origin.traceparent("/v1/products/traced"), "traceparent seen by the origin");
            }
        });
    }

    private void originResilience() {
        report.section("Origin protection");
        report.check("a transient failure is retried within the retry limit", () -> {
            try (MegaCacheClient client = server.client()) {
                Map<String, Object> result = fetch(client, "origin:retry", "retrying", "/retry/1", false);
                expectEquals("refreshed", result.get("state"), "state after retries");
                expectEquals(3L, result.get("attempts"), "attempts reported");
                expectEquals(3, origin.hits("/retry/1"), "origin requests");
            }
        });
        report.check("an origin failure is an error, not a cached value", () -> {
            try (MegaCacheClient client = server.client()) {
                origin.fail("/v1/products/broken");
                expectFetchFailure(client, "origin:broken", "catalog", "/v1/products/broken");
                expect(client.get("origin:broken") == null, "a failed fetch must not store a value");
                origin.recover("/v1/products/broken");
                expectEquals("refreshed",
                    fetch(client, "origin:broken", "catalog", "/v1/products/broken", false).get("state"),
                    "fetch after recovery");
            }
        });
        report.check("the circuit breaker opens after repeated failures, then recovers", () -> {
            try (MegaCacheClient client = server.client()) {
                origin.fail("/flaky/1");
                for (int attempt = 0; attempt < 3; attempt++) {
                    expectFetchFailure(client, "origin:flaky", "flaky", "/flaky/1");
                }
                expectEquals(3, origin.hits("/flaky/1"), "origin requests before the breaker opens");
                expectEquals("open", breakerState(client, "flaky"), "breaker state after 3 failures");

                expectFetchFailure(client, "origin:flaky", "flaky", "/flaky/1");
                expectEquals(3, origin.hits("/flaky/1"), "an open breaker must not contact the origin");

                origin.recover("/flaky/1");
                Thread.sleep(1300);
                expectEquals("refreshed", fetch(client, "origin:flaky", "flaky", "/flaky/1", false).get("state"),
                    "half-open probe after the open period");
                expectEquals("closed", breakerState(client, "flaky"), "breaker state after a successful probe");
            }
        });
    }

    private void originRequestPolicy() {
        report.section("Origin request policy (SSRF protection)");
        report.check("a full URL is rejected", () -> {
            try (MegaCacheClient client = server.client()) {
                expectCommandError(() -> client.fetch("ssrf:url", "catalog", "http://127.0.0.1/v1/x", false, null));
                expectCommandError(() -> client.fetch("ssrf:scheme-relative", "catalog", "//evil.example/v1/x", false, null));
            }
        });
        report.check("a path outside the allowed prefixes is rejected", () -> {
            try (MegaCacheClient client = server.client()) {
                expectCommandError(() -> client.fetch("ssrf:prefix", "catalog", "/admin/secrets", false, null));
                expectEquals(0, origin.hits("/admin/secrets"), "origin requests");
            }
        });
        report.check("dot segments and encoded slashes are rejected", () -> {
            try (MegaCacheClient client = server.client()) {
                expectCommandError(() -> client.fetch("ssrf:dots", "catalog", "/v1/../admin/secrets", false, null));
                expectCommandError(() -> client.fetch("ssrf:encoded", "catalog", "/v1/..%2Fadmin", false, null));
                expectCommandError(() -> client.fetch("ssrf:backslash", "catalog", "/v1/\\admin", false, null));
            }
        });
        report.check("an unknown origin name is rejected", () -> {
            try (MegaCacheClient client = server.client()) {
                expectCommandError(() -> client.fetch("ssrf:unknown", "not-configured", "/v1/x", false, null));
            }
        });
    }

    // -------------------------------------------------------------- events

    private void freshnessEvents() {
        report.section("Freshness events");
        report.check("a change event invalidates the keys and tags its rule names", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("product:7", bytes("cached"), null);
                client.put("listing:shoes", bytes("cached"), policy(60, 60, "category:shoes"), null);
                client.set("product:8", bytes("untouched"), null);
                Map<String, Object> result = event(client, "evt-1", 1, "7", "shoes");
                expectEquals("processed", result.get("outcome"), "event outcome: " + result);
                expect(client.get("product:7") == null, "the changed product should be invalidated");
                expect(client.get("listing:shoes") == null, "the tagged listing should be invalidated");
                expectEquals("untouched", text(client.get("product:8")), "an unrelated product");
            }
        });
        report.check("a repeated event ID is a duplicate and invalidates nothing", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("product:7", bytes("recached"), null);
                Map<String, Object> result = event(client, "evt-1", 1, "7", "shoes");
                expectEquals("duplicate", result.get("outcome"), "event outcome: " + result);
                expectEquals("recached", text(client.get("product:7")), "value after the duplicate");
            }
        });
        report.check("a new event at an already checkpointed position is a replay", () -> {
            try (MegaCacheClient client = server.client()) {
                Map<String, Object> result = event(client, "evt-old", 1, "7", "shoes");
                expectEquals("replayed", result.get("outcome"), "event outcome: " + result);
                expectEquals("recached", text(client.get("product:7")), "value after the replay");
            }
        });
        report.check("a dependency edge also invalidates the derived key", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("product:42", bytes("cached"), null);
                client.set("page:42", bytes("cached"), null);
                Map<String, Object> result = event(client, "evt-2", 2, "42", "books");
                expectEquals("processed", result.get("outcome"), "event outcome: " + result);
                expect(client.get("product:42") == null, "the product should be invalidated");
                expect(client.get("page:42") == null, "the dependent page should be invalidated");
            }
        });
        report.check("an event its rule cannot render goes to the dead-letter queue", () -> {
            try (MegaCacheClient client = server.client()) {
                String malformed = "{\"event_id\":\"evt-3\",\"source\":\"postgres\",\"stream\":\"slot\","
                    + "\"position\":3,\"operation\":\"update\",\"payload\":{\"category\":\"books\"}}";
                Map<String, Object> result = Json.object(text(client.command("MC.EVENT", malformed)));
                expectEquals("dead_letter", result.get("outcome"), "event outcome: " + result);
                Map<String, Object> status = Json.object(text(client.command("MC.EVENT.STATUS")));
                expectEquals(Boolean.TRUE, status.get("enabled"), "events enabled");
                expect(status.toString().contains("evt-3") || number(status, "dead_letters") >= 1
                    || number(status, "dead_letter_count") >= 1, "dead letter not visible in status: " + status);
            }
        });
        report.check("POST /v1/events ingests an event over HTTP", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("product:9", bytes("cached"), null);
                HttpResult response = server.send("POST", "/v1/events", eventJson("evt-4", 4, "9", "toys"), null, null);
                expect(response.status >= 200 && response.status < 300, "HTTP response: " + response);
                expectEquals("processed", response.json().get("outcome"), "event outcome: " + response);
                expect(client.get("product:9") == null, "the changed product should be invalidated");
            }
        });
        report.check("a signed webhook is accepted; a bad signature and a replayed delivery are refused", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("product:10", bytes("cached"), null);
                String body = "{\"event_id\":\"hook-1\",\"stream\":\"hook\",\"position\":1,"
                    + "\"operation\":\"update\",\"payload\":{\"id\":\"10\",\"category\":\"toys\"}}";
                String timestamp = Long.toString(System.currentTimeMillis() / 1000);

                HttpResult forged = webhook(body, timestamp, "delivery-forged", "sha256=" + "0".repeat(64));
                expectEquals(401, forged.status, "status for a bad signature");
                expectEquals("cached", text(client.get("product:10")), "value after the forged webhook");

                String signature = sign(body, timestamp, "delivery-1");
                HttpResult accepted = webhook(body, timestamp, "delivery-1", signature);
                expect(accepted.status >= 200 && accepted.status < 300, "signed webhook response: " + accepted);
                expect(client.get("product:10") == null, "the webhook should invalidate the product");

                HttpResult replayed = webhook(body, timestamp, "delivery-1", signature);
                expect(replayed.status >= 400, "a replayed delivery was accepted: " + replayed);
            }
        });
    }

    // ---------------------------------------------------------------- HTTP

    private void httpApi() {
        report.section("HTTP API");
        report.check("PUT, GET and DELETE a JSON value", () -> {
            String body = "{\"value\":{\"id\":123,\"name\":\"Desk\"},\"ttl_seconds\":300,"
                + "\"stale_seconds\":900,\"tags\":[\"http-tag\"]}";
            expectEquals(201, server.send("PUT", "/v1/cache/http%3Adesk", body, null, null).status, "PUT status");
            HttpResult read = server.get("/v1/cache/http%3Adesk", null, null);
            expectEquals(200, read.status, "GET status");
            expectEquals("fresh", read.json().get("state"), "state");
            expectEquals(123L, Json.at(read.json(), "value", "id"), "value.id");
            expectEquals(200, server.send("DELETE", "/v1/cache/http%3Adesk", null, null, null).status, "DELETE status");
            expectEquals(404, server.get("/v1/cache/http%3Adesk", null, null).status, "GET after DELETE");
            expectEquals(404, server.send("DELETE", "/v1/cache/http%3Adesk", null, null, null).status, "second DELETE");
        });
        report.check("a value written over HTTP is readable over RESP as compact JSON", () -> {
            try (MegaCacheClient client = server.client()) {
                server.send("PUT", "/v1/cache/http%3Ashared", "{\"value\":{\"id\":5},\"ttl_seconds\":60}", null, null);
                expectEquals("{\"id\":5}", text(client.get("http:shared")), "RESP view of the HTTP value");
            }
        });
        report.check("a binary value written over RESP is base64-marked over HTTP", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("http:binary", new byte[] {0, 1, 2}, Duration.ofSeconds(60));
                Map<String, Object> read = server.get("/v1/cache/http%3Abinary", null, null).json();
                expectEquals("AAEC", Json.at(read, "value", "$binary"), "base64 payload");
                expectEquals("base64", Json.at(read, "value", "$encoding"), "encoding marker");
            }
        });
        report.check("GET of an entry without expiry (plain SET) returns valid JSON", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("http:persistent", bytes("forever"), null);
                HttpResult read = server.get("/v1/cache/http%3Apersistent", null, null);
                expectEquals(200, read.status, "GET status");
                expectEquals("fresh", read.json().get("state"), "state");
                expect(read.json().get("expires_in_seconds") == null, "no deadline should be reported as null");
            }
        });
        report.check("POST /v1/lease gives 201 to the owner and 202 to the next caller", () -> {
            HttpResult owner = server.send("POST", "/v1/lease/http%3Alease", null, null, null);
            expectEquals(201, owner.status, "first lease status");
            String token = String.valueOf(owner.json().get("lease_token"));
            expectEquals(202, server.send("POST", "/v1/lease/http%3Alease", null, null, null).status, "second lease status");
            String write = "{\"value\":\"loaded\",\"ttl_seconds\":60,\"lease_token\":" + Json.quote(token) + "}";
            expectEquals(201, server.send("PUT", "/v1/cache/http%3Alease", write, null, null).status, "leased PUT");
            HttpResult after = server.send("POST", "/v1/lease/http%3Alease", null, null, null);
            expectEquals(200, after.status, "lease status once the value exists");
            expectEquals("fresh", after.json().get("state"), "state once the value exists");
        });
        report.check("POST /v1/invalidate removes tagged entries", () -> {
            server.send("PUT", "/v1/cache/http%3At1", "{\"value\":1,\"ttl_seconds\":60,\"tags\":[\"http-group\"]}", null, null);
            server.send("PUT", "/v1/cache/http%3At2", "{\"value\":2,\"ttl_seconds\":60,\"tags\":[\"http-group\"]}", null, null);
            HttpResult result = server.send("POST", "/v1/invalidate", "{\"tags\":[\"http-group\"]}", null, null);
            expectEquals(200, result.status, "invalidate status");
            expectEquals(2L, result.json().get("invalidated"), "invalidated count");
            expectEquals(404, server.get("/v1/cache/http%3At1", null, null).status, "GET after invalidation");
        });
        report.check("POST /v1/fetch reads through an origin", () -> {
            HttpResult result = server.send("POST", "/v1/fetch/http%3Afetched",
                "{\"origin\":\"catalog\",\"path\":\"/v1/products/http\"}", null, null);
            expectEquals(200, result.status, "fetch status: " + result);
            expectEquals("refreshed", result.json().get("state"), "fetch state");
            HttpResult rejected = server.send("POST", "/v1/fetch/http%3Arejected",
                "{\"origin\":\"catalog\",\"path\":\"/admin/secrets\"}", null, null);
            expectEquals(400, rejected.status, "status for a disallowed path");
        });
        report.check("malformed requests get 400, not a server error", () -> {
            expectEquals(400, server.send("PUT", "/v1/cache/http%3Abad", "{not json", null, null).status, "invalid JSON");
            expectEquals(400, server.send("PUT", "/v1/cache/http%3Abad", "{\"ttl_seconds\":60}", null, null).status,
                "missing value");
            expectEquals(400, server.send("PUT", "/v1/cache/http%3Abad", "{\"value\":1,\"ttl_seconds\":-5}", null, null).status,
                "negative TTL");
        });
    }

    // ------------------------------------------------------------- cluster

    private void clusterAndOperations() {
        report.section("Cluster view and operations endpoints");
        report.check("MC.STATUS reports three healthy logical nodes", () -> {
            try (MegaCacheClient client = server.client()) {
                Map<String, Object> status = Json.object(client.status());
                expectEquals(Boolean.FALSE, status.get("degraded"), "degraded flag");
                expectEquals(3L, status.get("total_nodes"), "total nodes");
                expectEquals(3L, status.get("healthy_nodes"), "healthy nodes");
                expectEquals("node-a", Json.at(status, "leader", "node_id"), "leader");
            }
        });
        report.check("MC.TOPOLOGY places a key on three distinct owners", () -> {
            try (MegaCacheClient client = server.client()) {
                client.set("cluster:key", bytes("x"), null);
                Map<String, Object> topology = Json.object(text(client.command("MC.TOPOLOGY", "cluster:key")));
                String rendered = topology.toString();
                expect(rendered.contains("node-a") && rendered.contains("node-b") && rendered.contains("node-c"),
                    "expected all three nodes to own the key: " + rendered);
            }
        });
        report.check("the invalidation cursor reports changes only after a mutation", () -> {
            try (MegaCacheClient client = server.client()) {
                Map<String, Object> first = Json.object(text(client.command("MC.INVALIDATIONS")));
                String cursor = String.valueOf(first.get("cursor"));
                Map<String, Object> idle = Json.object(text(client.command("MC.INVALIDATIONS", cursor)));
                expectEquals(Boolean.FALSE, idle.get("changed"), "changed flag with no mutation");
                client.set("cluster:cursor", bytes("x"), null);
                Map<String, Object> after = Json.object(text(client.command("MC.INVALIDATIONS", cursor)));
                expectEquals(Boolean.TRUE, after.get("changed"), "changed flag after a write");
            }
        });
        report.check("health, readiness, metrics and stats endpoints respond", () -> {
            expectEquals(200, server.get("/healthz", null, null).status, "/healthz");
            expectEquals(200, server.get("/readyz", null, null).status, "/readyz");
            HttpResult metrics = server.get("/metrics", null, null);
            expectEquals(200, metrics.status, "/metrics");
            expect(metrics.body.contains("megacache_"), "metrics should expose megacache_ series");
            expect(!metrics.body.contains("core:a") && !metrics.body.contains("product:7"),
                "metrics must not expose cache keys");
            expectEquals(200, server.get("/v1/stats", null, null).status, "/v1/stats");
        });
    }

    private void intelligence() {
        report.section("Cache intelligence");
        report.check("MC.EXPLAIN describes a key without leaking its value", () -> {
            try (MegaCacheClient client = server.client()) {
                client.put("intel:key", bytes("TOP-SECRET-VALUE"), policy(60, 60), null);
                for (int index = 0; index < 5; index++) client.get("intel:key");
                String explained = text(client.command("MC.EXPLAIN", "intel:key"));
                Map<String, Object> document = Json.object(explained);
                expectEquals("fresh", Json.at(document, "current", "state"), "explained state");
                expectEquals(5L, Json.at(document, "evidence", "hits"), "recorded hits");
                expect(!explained.contains("TOP-SECRET-VALUE"), "explain leaked the cached value");
                HttpResult http = server.get("/v1/explain/intel%3Akey", null, null);
                expectEquals(200, http.status, "HTTP explain status");
                expect(!http.body.contains("TOP-SECRET-VALUE"), "HTTP explain leaked the cached value");
            }
        });
        report.check("recommendations, experiments and policy simulation return documents", () -> {
            try (MegaCacheClient client = server.client()) {
                Json.object(text(client.command("MC.RECOMMENDATIONS", "10")));
                Json.object(text(client.command("MC.EXPERIMENTS")));
                String simulation = "{\"policy\":{\"min_ttl_seconds\":5,\"max_ttl_seconds\":600},\"records\":["
                    + "{\"key\":\"catalog:product:1\",\"base_ttl_seconds\":300,\"accesses\":100,\"loads\":10,\"changes\":8}]}";
                Map<String, Object> simulated = Json.object(text(client.command("MC.POLICY.SIMULATE", simulation)));
                Object records = simulated.get("records");
                expect(records instanceof List && ((List<?>) records).size() == 1, "simulation records: " + simulated);
                Object ttl = ((Map<?, ?>) ((List<?>) records).get(0)).get("simulated_ttl_seconds");
                expect(ttl instanceof Number && ((Number) ttl).doubleValue() < 300,
                    "a key that changes on 80% of loads should get a TTL below its 300s base, got " + ttl);
            }
        });
    }

    // ------------------------------------------------------------- helpers

    private static Map<String, Object> fetch(
        MegaCacheClient client, String key, String originName, String path, boolean refresh
    ) throws Exception {
        return Json.object(client.fetch(key, originName, path, refresh, null));
    }

    /** A failed fetch surfaces either as a RESP error or as a document carrying an error. */
    private static void expectFetchFailure(MegaCacheClient client, String key, String originName, String path)
        throws Exception {
        try {
            Map<String, Object> result = fetch(client, key, originName, path, false);
            expect(result.get("error") != null, "expected the fetch to fail but got " + result);
        } catch (CommandException expected) {
            // A RESP error is the documented failure shape.
        }
    }

    private static String breakerState(MegaCacheClient client, String originName) throws Exception {
        Map<String, Object> origins = Json.object(text(client.command("MC.ORIGINS")));
        Object state = Json.at(origins, originName, "breaker_state");
        expect(state != null, "origin " + originName + " not present in " + origins);
        return String.valueOf(state);
    }

    /** Opens the connections one at a time so a check measures the feature, not connection bursts. */
    private List<MegaCacheClient> connected(int count) throws Exception {
        List<MegaCacheClient> clients = new ArrayList<>();
        for (int index = 0; index < count; index++) {
            MegaCacheClient client = server.client();
            client.ping();
            clients.add(client);
        }
        return clients;
    }

    private static String eventJson(String id, long position, String productId, String category) {
        return "{\"event_id\":" + Json.quote(id) + ",\"source\":\"postgres\",\"stream\":\"slot\","
            + "\"position\":" + position + ",\"operation\":\"update\","
            + "\"payload\":{\"id\":" + Json.quote(productId) + ",\"category\":" + Json.quote(category) + "}}";
    }

    private static Map<String, Object> event(
        MegaCacheClient client, String id, long position, String productId, String category
    ) throws Exception {
        return Json.object(text(client.command("MC.EVENT", eventJson(id, position, productId, category))));
    }

    private HttpResult webhook(String body, String timestamp, String delivery, String signature) throws Exception {
        return server.send("POST", "/v1/events/webhook/catalog-hook", body, null, null,
            "X-MegaCache-Timestamp", timestamp,
            "X-MegaCache-Delivery", delivery,
            "X-MegaCache-Signature", signature);
    }

    private static String sign(String body, String timestamp, String delivery) throws Exception {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        payload.write(bytes("megacache-webhook-v2|"));
        for (String field : new String[] {"catalog-hook", timestamp, delivery, body}) {
            byte[] raw = bytes(field);
            payload.write(bytes(raw.length + ":"));
            payload.write(raw);
        }
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(bytes(HOOK_SECRET), "HmacSHA256"));
        StringBuilder hex = new StringBuilder("sha256=");
        for (byte value : mac.doFinal(payload.toByteArray())) hex.append(String.format("%02x", value));
        return hex.toString();
    }

    private static long number(Map<String, Object> document, String name) {
        Object value = document.get(name);
        return value instanceof Number ? ((Number) value).longValue() : 0;
    }

    static CachePolicy policy(int ttlSeconds, int staleSeconds, String... tags) {
        CachePolicy policy = new CachePolicy();
        policy.ttl = Duration.ofSeconds(ttlSeconds);
        policy.stale = Duration.ofSeconds(staleSeconds);
        policy.tags = tags.length == 0 ? Collections.emptyList() : Arrays.asList(tags);
        return policy;
    }

    static void expectCommandError(Report.Check action) throws Exception {
        try {
            action.run();
        } catch (CommandException expected) {
            return;
        }
        throw new AssertionError("expected the server to reject the command, but it succeeded");
    }

    static byte[] bytes(String value) { return value.getBytes(StandardCharsets.UTF_8); }

    static String text(Object value) {
        if (value == null) return null;
        return value instanceof byte[] ? new String((byte[]) value, StandardCharsets.UTF_8) : String.valueOf(value);
    }

    private static String resp(String... parts) {
        StringBuilder out = new StringBuilder("*" + parts.length + "\r\n");
        for (String part : parts) out.append('$').append(bytes(part).length).append("\r\n").append(part).append("\r\n");
        return out.toString();
    }

    private static String readExactly(InputStream input, int length) throws Exception {
        byte[] buffer = new byte[length];
        int offset = 0;
        while (offset < length) {
            int count = input.read(buffer, offset, length - offset);
            if (count < 0) break;
            offset += count;
        }
        return new String(buffer, 0, offset, StandardCharsets.UTF_8);
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static String originsDocument(int port) {
        String common = "\"base_url\":\"http://127.0.0.1:" + port + "\",\"allowed_hosts\":[\"127.0.0.1\"],"
            + "\"allowed_ports\":[" + port + "],\"allowed_ip_networks\":[\"127.0.0.1/32\"],\"timeout_seconds\":3,";
        return "{\"origins\":["
            + "{\"name\":\"catalog\"," + common + "\"allowed_path_prefixes\":[\"/v1/\"],\"ttl_seconds\":300,"
            + "\"retry_attempts\":0,\"negative_statuses\":[404],\"negative_ttl_seconds\":30,"
            + "\"queue_timeout_seconds\":3,\"breaker_failure_threshold\":50,\"tags\":[\"origin:catalog\"]},"
            + "{\"name\":\"swr\"," + common + "\"allowed_path_prefixes\":[\"/swr/\"],\"ttl_seconds\":1,"
            + "\"stale_while_revalidate_seconds\":20,\"retry_attempts\":0},"
            + "{\"name\":\"sie\"," + common + "\"allowed_path_prefixes\":[\"/sie/\"],\"ttl_seconds\":1,"
            + "\"stale_if_error_seconds\":30,\"retry_attempts\":0},"
            + "{\"name\":\"retrying\"," + common + "\"allowed_path_prefixes\":[\"/retry/\"],\"retry_attempts\":2,"
            + "\"retry_backoff_seconds\":0.01,\"retry_max_backoff_seconds\":0.05},"
            + "{\"name\":\"flaky\"," + common + "\"allowed_path_prefixes\":[\"/flaky/\"],\"retry_attempts\":0,"
            + "\"breaker_failure_threshold\":3,\"breaker_open_seconds\":1,\"breaker_half_open_requests\":1}"
            + "]}";
    }

    private static String eventsDocument() {
        return "{\"rules\":[{\"name\":\"product-change\",\"sources\":[\"postgres\",\"catalog-hook\"],"
            + "\"operations\":[\"insert\",\"update\",\"delete\"],"
            + "\"keys\":[\"product:{payload.id}\"],\"tags\":[\"category:{payload.category}\"]}],"
            + "\"dependencies\":[{\"dependency\":\"product:42\",\"dependent\":\"page:42\"}],"
            + "\"webhooks\":[{\"name\":\"catalog-hook\",\"secret_env\":\"MEGACACHE_HOOK_SECRET\","
            + "\"tolerance_seconds\":300}]}";
    }
}
