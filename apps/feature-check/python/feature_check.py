#!/usr/bin/env python3
"""MegaCache feature check through the Python SDK.

Run it with ``apps/feature-check/run.sh python``; the harness supplies the
servers described in ``apps/feature-check/harness.py``.
"""

import json
import os
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "src"))

from megacache.client import (  # noqa: E402
    CachePolicy,
    MegaCacheClient,
    MegaCacheCommandError,
)

HOST = os.environ["MEGACACHE_CHECK_HOST"]
PORT = int(os.environ["MEGACACHE_CHECK_PORT"])
MANAGED_PORT = int(os.environ["MEGACACHE_CHECK_MANAGED_PORT"])
TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

passed = 0
failures = []


def section(name):
    print("\n" + name)


def check(name, body):
    global passed
    try:
        body()
    except Exception as error:  # a check failure must not stop the run
        reason = str(error) if isinstance(error, AssertionError) else repr(error)
        failures.append("{}: {}".format(name, reason))
        print("  FAIL  " + name)
        print("        " + reason)
    else:
        passed += 1
        print("  PASS  " + name)


def expect(condition, message):
    if not condition:
        raise AssertionError(message)


def expect_equal(expected, actual, what):
    expect(expected == actual, "{}: expected <{}> but was <{}>".format(what, expected, actual))


def expect_rejected(action):
    """The server must answer the action with a command error."""
    try:
        action()
    except MegaCacheCommandError as error:
        return error
    raise AssertionError("expected the server to reject the command, but it succeeded")


def client():
    return MegaCacheClient(HOST, PORT, invalidation_poll_seconds=0)


def tenant_client(username, password=None):
    return MegaCacheClient(
        HOST,
        MANAGED_PORT,
        password or "pw-" + username,
        username=username,
        invalidation_poll_seconds=0,
    )


def fetch_body(result):
    return json.loads(result.value)


def command_json(connection, *parts):
    return json.loads(connection.command(*parts))


def event(connection, event_id, position, product_id, category):
    return command_json(
        connection,
        "MC.EVENT",
        json.dumps(
            {
                "event_id": event_id,
                "source": "postgres",
                "stream": "slot",
                "position": position,
                "operation": "update",
                "payload": {"id": product_id, "category": category},
            }
        ),
    )


# ------------------------------------------------------------------ core


def core_commands():
    section("Core cache commands")

    def ping():
        with client() as cache:
            expect_equal("PONG", cache.ping(), "PING")

    def set_get():
        with client() as cache:
            cache.set("core:a", "one")
            expect_equal(b"one", cache.get("core:a"), "first value")
            cache.set("core:a", "two")
            expect_equal(b"two", cache.get("core:a"), "overwritten value")

    def missing():
        with client() as cache:
            expect(cache.get("core:never-written") is None, "expected nil for a missing key")

    def binary():
        with client() as cache:
            value = bytes(range(256))
            cache.set("core:binary", value)
            expect_equal(value, cache.get("core:binary"), "binary round trip")

    def delete_exists():
        with client() as cache:
            cache.set("core:d1", "x")
            cache.set("core:d2", "x")
            expect_equal(2, cache.exists("core:d1", "core:d2", "core:d-missing"), "EXISTS")
            expect_equal(2, cache.delete("core:d1", "core:d2", "core:d-missing"), "DEL")
            expect_equal(0, cache.exists("core:d1", "core:d2"), "EXISTS after DEL")

    def mset_mget():
        with client() as cache:
            cache.mset((("core:m1", "v1"), ("core:m2", "v2")))
            expect_equal(
                [b"v2", None, b"v1"],
                cache.mget(("core:m2", "core:m-missing", "core:m1")),
                "MGET",
            )

    def ttl():
        with client() as cache:
            cache.set("core:persistent", "x")
            expect_equal(-1, cache.ttl("core:persistent"), "persistent TTL")
            expect_equal(-2, cache.ttl("core:ttl-missing"), "absent TTL")
            cache.set("core:expiring", "x", 100)
            remaining = cache.ttl("core:expiring")
            expect(90 < remaining <= 100, "TTL after SET EX 100 was {}".format(remaining))

    def expire():
        with client() as cache:
            cache.set("core:expire", "x")
            expect(cache.expire("core:expire", 50), "EXPIRE on an existing key")
            remaining = cache.ttl("core:expire")
            expect(40 < remaining <= 50, "TTL after EXPIRE 50 was {}".format(remaining))
            expect(not cache.expire("core:expire-missing", 50), "EXPIRE on a missing key")

    def expiry():
        with client() as cache:
            cache.set("core:short", "x", 1)
            expect_equal(b"x", cache.get("core:short"), "before expiry")
            time.sleep(1.3)
            expect(cache.get("core:short") is None, "value still readable after its TTL")

    def unsupported():
        with client() as cache:
            expect_rejected(lambda: cache.command("LPUSH", "core:list", "x"))
            expect_equal("PONG", cache.ping(), "connection still usable after an error")

    check("PING answers PONG", ping)
    check("SET then GET returns the value; overwrite replaces it", set_get)
    check("GET of a missing key returns nil", missing)
    check("values are binary safe", binary)
    check("DEL and EXISTS count keys", delete_exists)
    check("MSET then MGET keeps request order and nil for missing", mset_mget)
    check("TTL is -1 for persistent, -2 for absent, positive after SET EX", ttl)
    check("EXPIRE sets a deadline on an existing key only", expire)
    check("a key with SET EX 1 is gone after it expires", expiry)
    check("an unsupported command is a typed error and the connection survives", unsupported)


def bounded_memory():
    section("Bounded memory")

    def oversized():
        with client() as cache:
            expect_rejected(lambda: cache.set("cap:huge", b"x" * 16384))
            expect(cache.get("cap:huge") is None, "rejected entry must not be stored")

    def eviction():
        with client() as cache:
            cache.command("FLUSHDB")
            for index in range(200):
                cache.set("cap:k{}".format(index), "v")
            expect_equal(200, cache.command("DBSIZE"), "DBSIZE at the limit")
            expect_equal(b"v", cache.get("cap:k0"), "touch the oldest key")
            for index in range(50):
                cache.set("cap:extra{}".format(index), "v")
            expect_equal(200, cache.command("DBSIZE"), "DBSIZE after 50 more writes")
            expect(cache.get("cap:k0") is not None, "recently read key was evicted")
            expect(cache.get("cap:k1") is None, "least recently used key was not evicted")
            cache.command("FLUSHDB")

    check("an entry above the per-entry byte limit is rejected", oversized)
    check("LRU eviction keeps the entry count at the limit and keeps recently read keys", eviction)


# ------------------------------------------------------------- freshness


def fresh_and_stale():
    section("Fresh and stale windows")

    def windows():
        with client() as cache:
            cache.put("fresh:a", "v1", ttl_seconds=1, stale_seconds=2)
            fresh = cache.lease("fresh:a")
            expect_equal("fresh", fresh.state, "state inside TTL")
            expect_equal(b"v1", fresh.value, "fresh value")
            time.sleep(1.2)
            expect_equal(b"v1", cache.get("fresh:a"), "GET while stale")
            expect_equal("stale_lease", cache.lease("fresh:a").state, "state after TTL")
            time.sleep(2.0)
            expect(cache.get("fresh:a") is None, "value survived past its stale window")

    def stale_lease():
        with client() as first, client() as second:
            first.put("fresh:b", "old", ttl_seconds=1, stale_seconds=30)
            time.sleep(1.2)
            owner = first.lease("fresh:b")
            expect_equal("stale_lease", owner.state, "first stale reader")
            expect_equal(b"old", owner.value, "stale value for the lease owner")
            follower = second.lease("fresh:b")
            expect_equal("stale", follower.state, "second stale reader")
            expect_equal(b"old", follower.value, "stale value for the follower")
            first.put("fresh:b", "new", ttl_seconds=60, stale_seconds=60, lease_token=owner.lease_token)
            refreshed = second.lease("fresh:b")
            expect_equal("fresh", refreshed.state, "state after the refresh write")
            expect_equal(b"new", refreshed.value, "refreshed value")

    check("an entry moves fresh -> stale -> miss as its windows pass", windows)
    check("a stale read hands one caller a refresh lease; others keep getting stale", stale_lease)


def refresh_leases():
    section("Refresh leases (stampede prevention)")

    def first_and_next():
        with client() as first, client() as second:
            owner = first.lease("lease:a")
            expect_equal("lease", owner.state, "first caller")
            expect(owner.lease_token, "lease token missing")
            waiter = second.lease("lease:a")
            expect_equal("loading", waiter.state, "second caller")
            expect(waiter.retry_after_seconds > 0, "loading should include a retry interval")
            first.put("lease:a", "loaded", ttl_seconds=60, stale_seconds=60, lease_token=owner.lease_token)
            expect_equal("fresh", second.lease("lease:a").state, "after the owner writes")

    def wrong_token():
        with client() as cache:
            owner = cache.lease("lease:b")
            expect_rejected(lambda: cache.put("lease:b", "forged", ttl_seconds=60, lease_token="not-the-token"))
            expect(cache.get("lease:b") is None, "forged write must not be stored")
            cache.put("lease:b", "real", ttl_seconds=60, lease_token=owner.lease_token)
            expect_equal(b"real", cache.get("lease:b"), "write with the real token")

    def single_use():
        with client() as cache:
            owner = cache.lease("lease:c")
            cache.put("lease:c", "first", ttl_seconds=60, lease_token=owner.lease_token)
            expect_rejected(lambda: cache.put("lease:c", "second", ttl_seconds=60, lease_token=owner.lease_token))
            expect_equal(b"first", cache.get("lease:c"), "value after the rejected reuse")

    def expires():
        with client() as first, client() as second:
            expect_equal("lease", first.lease("lease:d").state, "first caller")
            expect_equal("loading", second.lease("lease:d").state, "second caller while the lease is live")
            time.sleep(2.3)
            expect_equal("lease", second.lease("lease:d").state, "second caller after the lease expired")

    def stampede():
        callers = 40
        connections = [client() for _ in range(callers)]
        for connection in connections:
            connection.ping()
        start = threading.Event()
        states = []

        def call(connection):
            start.wait()
            states.append(connection.lease("lease:stampede").state)

        threads = [threading.Thread(target=call, args=(connection,)) for connection in connections]
        for thread in threads:
            thread.start()
        start.set()
        for thread in threads:
            thread.join()
        for connection in connections:
            connection.close()
        expect_equal(1, states.count("lease"), "callers that received the lease")
        expect_equal(callers - 1, states.count("loading"), "callers told to wait")

    check("on a miss the first caller gets the lease, the next is told to wait", first_and_next)
    check("a write with a wrong lease token is rejected and stores nothing", wrong_token)
    check("a lease token can be used for one write only", single_use)
    check("an abandoned lease expires and another caller can take over", expires)
    check("40 concurrent callers on one missing key produce exactly one lease", stampede)


def tag_invalidation():
    section("Tag invalidation")

    def exact():
        with client() as cache:
            cache.put("tag:p1", "x", ttl_seconds=60, tags=("catalog", "product:1"))
            cache.put("tag:p2", "x", ttl_seconds=60, tags=("catalog", "product:2"))
            cache.put("tag:user", "x", ttl_seconds=60, tags=("users",))
            cache.set("tag:untagged", "x")
            expect_equal(1, cache.invalidate("product:1"), "entries removed by product:1")
            expect(cache.get("tag:p1") is None, "tag:p1 should be gone")
            expect(cache.get("tag:p2") is not None, "tag:p2 should remain")
            expect_equal(1, cache.invalidate("catalog"), "entries removed by catalog")
            expect(cache.get("tag:user") is not None, "tag:user should remain")
            expect(cache.get("tag:untagged") is not None, "untagged key should remain")
            expect_equal(0, cache.invalidate("catalog"), "second invalidation of the same tag")

    def union():
        with client() as cache:
            cache.put("tag:u1", "x", ttl_seconds=60, tags=("red",))
            cache.put("tag:u2", "x", ttl_seconds=60, tags=("blue",))
            cache.put("tag:u3", "x", ttl_seconds=60, tags=("red", "blue"))
            expect_equal(3, cache.invalidate("red", "blue"), "entries removed by red+blue")

    check("invalidating a tag removes exactly the entries carrying it", exact)
    check("several tags in one call remove the union once", union)


# ------------------------------------------------------------------- SDK


def load_through():
    section("SDK get_or_load")
    policy = CachePolicy(ttl_seconds=60, stale_seconds=60)

    def coalesced():
        loads = []

        def loader():
            loads.append(1)
            time.sleep(0.2)
            return b"loaded"

        with client() as cache:
            results = []
            threads = [
                threading.Thread(
                    target=lambda: results.append(cache.get_or_load("sdk:coalesce", loader, policy).value)
                )
                for _ in range(16)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            expect_equal([b"loaded"] * 16, results, "values seen by 16 threads")
            expect_equal(1, len(loads), "loader invocations")
        with client() as other:
            value = other.get_or_load("sdk:coalesce", lambda: b"reloaded", policy).value
            expect_equal(b"loaded", value, "a second client reads the stored value")

    def invalidated():
        loads = []

        def loader():
            loads.append(1)
            return "v{}".format(len(loads)).encode()

        tagged = CachePolicy(ttl_seconds=60, stale_seconds=60, tags=("sdk-tag",))
        with client() as reader, client() as writer:
            expect_equal(b"v1", reader.get_or_load("sdk:invalidated", loader, tagged).value, "first load")
            expect_equal(b"v1", reader.get_or_load("sdk:invalidated", loader, tagged).value, "served from cache")
            expect_equal(1, writer.invalidate("sdk-tag"), "entries invalidated")
            expect_equal(b"v2", reader.get_or_load("sdk:invalidated", loader, tagged).value, "after invalidation")

    def failing():
        def broken():
            raise RuntimeError("database down")

        with client() as cache:
            try:
                cache.get_or_load("sdk:failing", broken, policy)
            except RuntimeError:
                pass
            else:
                raise AssertionError("loader failure was swallowed")
            expect(cache.get("sdk:failing") is None, "a failed load must not store a value")
            expect_equal(b"ok", cache.get_or_load("sdk:failing", lambda: b"ok", policy).value, "next load")

    check("concurrent callers on one key run the loader once", coalesced)
    check("tag invalidation by another client forces the next load", invalidated)
    check("a failing loader raises and caches nothing", failing)


# ---------------------------------------------------------------- origin


def origins():
    section("Read-through HTTP origins")

    def cached():
        with client() as cache:
            first = cache.fetch("origin:p1", "catalog", "/v1/products/1")
            expect_equal("refreshed", first.state, "first fetch state")
            expect_equal(200, first.status_code, "origin status")
            expect_equal(1, fetch_body(first)["version"], "origin requests after the first fetch")
            second = cache.fetch("origin:p1", "catalog", "/v1/products/1")
            expect_equal("fresh", second.state, "second fetch state")
            expect_equal(1, fetch_body(second)["version"], "origin requests after the second fetch")

    def refresh():
        with client() as cache:
            forced = cache.fetch("origin:p1", "catalog", "/v1/products/1", refresh=True)
            expect_equal("refreshed", forced.state, "forced fetch state")
            expect_equal(2, fetch_body(forced)["version"], "origin requests after REFRESH")

    def coalesced():
        callers = 20
        connections = [client() for _ in range(callers)]
        for connection in connections:
            connection.ping()
        start = threading.Event()
        versions = []

        def call(connection):
            start.wait()
            versions.append(fetch_body(connection.fetch("origin:slow", "catalog", "/v1/slow/1"))["version"])

        threads = [threading.Thread(target=call, args=(connection,)) for connection in connections]
        for thread in threads:
            thread.start()
        start.set()
        for thread in threads:
            thread.join()
        for connection in connections:
            connection.close()
        expect_equal([1] * callers, versions, "origin request seen by each caller")

    def negative():
        with client() as cache:
            first = cache.fetch("origin:gone", "catalog", "/v1/missing/1")
            expect_equal("negative", first.state, "first fetch state")
            expect_equal(404, first.status_code, "origin status")
            expect_equal("negative", cache.fetch("origin:gone", "catalog", "/v1/missing/1").state, "second fetch")
            expect(cache.get("origin:gone") is None, "a negative entry must look like a miss to GET")

    def origin_tag():
        with client() as cache:
            cache.fetch("origin:tagged", "catalog", "/v1/products/tagged")
            expect(cache.get("origin:tagged") is not None, "plain GET of an origin value")
            expect(cache.invalidate("origin:catalog") >= 1, "origin tag should invalidate entries")
            expect(cache.get("origin:tagged") is None, "origin entry should be gone")

    def stale_while_revalidate():
        with client() as cache:
            expect_equal("refreshed", cache.fetch("origin:swr", "swr", "/swr/1").state, "first fetch")
            time.sleep(1.3)
            stale = cache.fetch("origin:swr", "swr", "/swr/1")
            expect_equal("stale", stale.state, "fetch after TTL")
            expect_equal(1, fetch_body(stale)["version"], "stale value version")
            deadline = time.monotonic() + 3
            while fetch_body(cache.fetch("origin:swr", "swr", "/swr/1"))["version"] != 2:
                expect(time.monotonic() < deadline, "the background refresh never became visible")
                time.sleep(0.05)

    def stale_if_error():
        with client() as cache:
            expect_equal("refreshed", cache.fetch("origin:sie", "sie", "/sie/1").state, "first fetch")
            time.sleep(1.3)
            stale = cache.fetch("origin:sie", "sie", "/sie/1")
            expect_equal("stale_if_error", stale.state, "fetch while the origin fails")
            expect_equal(1, fetch_body(stale)["version"], "stale value version")
            recovered = cache.fetch("origin:sie", "sie", "/sie/1")
            expect_equal("refreshed", recovered.state, "fetch after recovery")
            expect_equal(3, fetch_body(recovered)["version"], "recovered value version")

    def traceparent():
        with client() as cache:
            traced = cache.fetch("origin:traced", "catalog", "/v1/products/traced", traceparent=TRACEPARENT)
            expect_equal(TRACEPARENT, fetch_body(traced)["traceparent"], "traceparent seen by the origin")

    check("first fetch contacts the origin, the second is served from cache", cached)
    check("REFRESH bypasses the fresh value", refresh)
    check("concurrent fetches of one slow key reach the origin once", coalesced)
    check("a 404 is cached as a negative entry and reads as a miss", negative)
    check("an origin value is readable with GET and removable by the origin tag", origin_tag)
    check("stale-while-revalidate returns stale at once and refreshes in the background", stale_while_revalidate)
    check("stale-if-error serves the old value only while the origin fails", stale_if_error)
    check("traceparent is forwarded to the origin", traceparent)


def origin_protection():
    section("Origin protection")

    def retried():
        with client() as cache:
            result = cache.fetch("origin:retry", "retrying", "/retry/1")
            expect_equal("refreshed", result.state, "state after retries")
            expect_equal(3, result.attempts, "attempts reported")
            expect_equal(3, fetch_body(result)["version"], "origin requests")

    def breaker():
        with client() as cache:
            for _ in range(3):
                expect_rejected(lambda: cache.fetch("origin:flaky", "flaky", "/flaky/1"))
            # The origin would answer 200 now, so an error proves the breaker is open.
            expect_rejected(lambda: cache.fetch("origin:flaky", "flaky", "/flaky/1"))
            expect(cache.get("origin:flaky") is None, "a failed fetch must not store a value")
            time.sleep(1.3)
            recovered = cache.fetch("origin:flaky", "flaky", "/flaky/1")
            expect_equal("refreshed", recovered.state, "half-open probe after the open period")
            expect_equal(4, fetch_body(recovered)["version"], "origin requests including the probe")

    def request_policy():
        with client() as cache:
            expect_rejected(lambda: cache.fetch("ssrf:url", "catalog", "http://127.0.0.1/v1/x"))
            expect_rejected(lambda: cache.fetch("ssrf:prefix", "catalog", "/admin/secrets"))
            expect_rejected(lambda: cache.fetch("ssrf:dots", "catalog", "/v1/../admin/secrets"))
            expect_rejected(lambda: cache.fetch("ssrf:unknown", "not-configured", "/v1/x"))

    check("a transient failure is retried within the retry limit", retried)
    check("the circuit breaker opens after repeated failures, then recovers", breaker)
    check("URLs, disallowed paths, dot segments and unknown origins are rejected", request_policy)


# ---------------------------------------------------------------- events


def events():
    section("Freshness events")

    def rule():
        with client() as cache:
            cache.set("product:7", "cached")
            cache.put("listing:shoes", "cached", ttl_seconds=60, tags=("category:shoes",))
            cache.set("product:8", "untouched")
            expect_equal("processed", event(cache, "evt-1", 1, "7", "shoes")["outcome"], "event outcome")
            expect(cache.get("product:7") is None, "the changed product should be invalidated")
            expect(cache.get("listing:shoes") is None, "the tagged listing should be invalidated")
            expect_equal(b"untouched", cache.get("product:8"), "an unrelated product")
            cache.set("product:7", "recached")
            expect_equal("duplicate", event(cache, "evt-1", 1, "7", "shoes")["outcome"], "repeated event")
            expect_equal(b"recached", cache.get("product:7"), "value after the duplicate")

    def dependency():
        with client() as cache:
            cache.set("product:42", "cached")
            cache.set("page:42", "cached")
            expect_equal("processed", event(cache, "evt-2", 2, "42", "books")["outcome"], "event outcome")
            expect(cache.get("product:42") is None, "the product should be invalidated")
            expect(cache.get("page:42") is None, "the dependent page should be invalidated")

    check("a change event invalidates its keys and tags; a repeat is a duplicate", rule)
    check("a dependency edge also invalidates the derived key", dependency)


def operations():
    section("Cluster view and intelligence")

    def status():
        with client() as cache:
            document = cache.status()
            expect_equal(False, document["degraded"], "degraded flag")
            expect_equal(3, document["healthy_nodes"], "healthy nodes")

    def explain():
        with client() as cache:
            cache.put("intel:key", "TOP-SECRET-VALUE", ttl_seconds=60)
            cache.get("intel:key")
            explained = cache.command("MC.EXPLAIN", "intel:key")
            text = explained.decode() if isinstance(explained, bytes) else explained
            expect_equal("fresh", json.loads(text)["current"]["state"], "explained state")
            expect("TOP-SECRET-VALUE" not in text, "explain leaked the cached value")

    check("MC.STATUS reports three healthy logical nodes", status)
    check("MC.EXPLAIN describes a key without leaking its value", explain)


# --------------------------------------------------------------- managed


def managed():
    section("Authentication, permissions and tenants")

    def credentials():
        with MegaCacheClient(HOST, MANAGED_PORT) as anonymous:
            expect_equal("NOAUTH", expect_rejected(lambda: anonymous.get("auth:key")).code, "error code")
        wrong = tenant_client("acme-admin", "not-the-password")
        expect_equal("WRONGPASS", expect_rejected(wrong.ping).code, "error code")
        wrong.close()
        with tenant_client("acme-admin") as admin:
            admin.set("auth:key", "ok")
            expect_equal(b"ok", admin.get("auth:key"), "authenticated round trip")

    def read_only():
        with tenant_client("acme-admin") as admin, tenant_client("acme-reader") as reader:
            admin.put("perm:doc", "content", ttl_seconds=60, tags=("perm-tag",))
            expect_equal(b"content", reader.get("perm:doc"), "read by the read-only user")
            expect_rejected(lambda: reader.set("perm:doc", "changed"))
            expect_rejected(lambda: reader.delete("perm:doc"))
            expect_rejected(lambda: reader.invalidate("perm-tag"))
            expect_equal(b"content", admin.get("perm:doc"), "value after the refused writes")

    def prefix():
        with tenant_client("acme-admin") as admin, tenant_client("acme-scoped") as scoped:
            admin.set("private:salary", "secret")
            scoped.set("public:page", "hello")
            expect_equal(b"hello", scoped.get("public:page"), "read inside the prefix")
            expect_rejected(lambda: scoped.get("private:salary"))
            expect_rejected(lambda: scoped.set("private:salary", "overwritten"))
            expect_equal(b"secret", admin.get("private:salary"), "value outside the prefix")

    def isolation():
        with tenant_client("acme-admin") as acme, tenant_client("globex-admin") as globex:
            acme.set("shared:key", "acme-value")
            expect(globex.get("shared:key") is None, "globex can read a key acme wrote")
            globex.set("shared:key", "globex-value")
            expect_equal(b"acme-value", acme.get("shared:key"), "acme's value")
            acme.put("iso:a", "x", ttl_seconds=60, tags=("common-tag",))
            globex.put("iso:g", "x", ttl_seconds=60, tags=("common-tag",))
            expect_equal(1, acme.invalidate("common-tag"), "entries acme invalidated")
            expect(globex.get("iso:g") is not None, "acme's invalidation removed a globex entry")

    def quota():
        with tenant_client("throttled-admin") as throttled:
            rejection = None
            for _ in range(40):
                try:
                    throttled.get("quota:rate")
                except MegaCacheCommandError as error:
                    rejection = error
                    break
            expect(rejection is not None, "40 rapid operations were accepted against a burst quota of 5")
            expect_equal("BUSY", rejection.code, "error code")

    check("missing and wrong credentials are refused; valid ones work", credentials)
    check("a read-only user can read but not write, delete or invalidate", read_only)
    check("a prefix-scoped user is confined to its key prefix", prefix)
    check("tenants have independent keys and tags", isolation)
    check("an operation-rate quota rejects the excess with a BUSY error", quota)


def main():
    print("MegaCache feature check (Python SDK)")
    core_commands()
    bounded_memory()
    fresh_and_stale()
    refresh_leases()
    tag_invalidation()
    load_through()
    origins()
    origin_protection()
    events()
    operations()
    managed()
    print("\n{} passed, {} failed".format(passed, len(failures)))
    for failure in failures:
        print("  - " + failure)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
