// MegaCache feature check through the C++ SDK.
//
// Run it with `apps/feature-check/run.sh cpp`; the harness supplies the
// servers described in apps/feature-check/harness.py.
#include "megacache.hpp"

#include <atomic>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using megacache::Client;
using megacache::CommandError;
using megacache::Lease;
using megacache::LeaseState;
using megacache::LoadState;
using megacache::Options;
using megacache::Policy;
using std::chrono::milliseconds;
using std::chrono::seconds;

namespace {

const std::string kTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

int port = 0;
int managed_port = 0;
int passed = 0;
std::vector<std::string> failures;

struct CheckFailure : std::runtime_error {
    using std::runtime_error::runtime_error;
};

void section(const std::string& name) { std::cout << "\n" << name << "\n"; }

void check(const std::string& name, const std::function<void()>& body) {
    try {
        body();
        passed++;
        std::cout << "  PASS  " << name << std::endl;
    } catch (const std::exception& error) {
        failures.push_back(name + ": " + error.what());
        std::cout << "  FAIL  " << name << "\n        " << error.what() << std::endl;
    }
}

void expect(bool condition, const std::string& message) {
    if (!condition) throw CheckFailure(message);
}

template <typename Value>
std::string show(const Value& value) {
    std::ostringstream text;
    text << value;
    return text.str();
}

// An absent value reads as "(nil)" in failure messages.
std::string show(const std::optional<std::string>& value) { return value ? *value : "(nil)"; }

template <typename Expected, typename Actual>
void expect_equal(const Expected& expected, const Actual& actual, const std::string& what) {
    if (!(actual == expected)) {
        throw CheckFailure(what + ": expected <" + show(expected) + "> but was <" + show(actual) + ">");
    }
}

// The server must answer the action with a command error; returns its code.
std::string expect_rejected(const std::function<void()>& action) {
    try {
        action();
    } catch (const CommandError& error) {
        return error.code();
    }
    throw CheckFailure("expected the server to reject the command, but it succeeded");
}

Options open_options() {
    Options options;
    options.host = std::getenv("MEGACACHE_CHECK_HOST");
    options.port = port;
    return options;
}

// Users on the managed server are named <tenant>-<role> with password pw-<username>.
Options tenant(const std::string& username, const std::string& password = "") {
    Options options;
    options.host = std::getenv("MEGACACHE_CHECK_HOST");
    options.port = managed_port;
    options.username = username;
    options.password = password.empty() ? "pw-" + username : password;
    return options;
}

Policy policy(int ttl, int stale, std::vector<std::string> tags = {}) {
    Policy result;
    result.ttl = seconds(ttl);
    result.stale = seconds(stale);
    result.tags = std::move(tags);
    return result;
}

bool has(const std::string& json, const std::string& fragment) { return json.find(fragment) != std::string::npos; }

// The origin body is a JSON string inside the document, so its quotes are escaped.
bool origin_version_is(const std::string& json, int version) {
    return has(json, "\\\"version\\\":" + std::to_string(version) + ",");
}

void pause(int millis) { std::this_thread::sleep_for(milliseconds(millis)); }

std::string event(Client& cache, const std::string& id, int position, const std::string& product,
                  const std::string& category) {
    return cache.command({"MC.EVENT",
        "{\"event_id\":\"" + id + "\",\"source\":\"postgres\",\"stream\":\"slot\",\"position\":"
        + std::to_string(position) + ",\"operation\":\"update\",\"payload\":{\"id\":\"" + product
        + "\",\"category\":\"" + category + "\"}}"}).text;
}

// -------------------------------------------------------------------- core

void core_commands() {
    section("Core cache commands");
    check("PING answers PONG", [] {
        Client cache(open_options());
        cache.ping();
    });
    check("SET then GET returns the value; overwrite replaces it", [] {
        Client cache(open_options());
        cache.set("core:a", "one");
        expect_equal("one", cache.get("core:a"), "first value");
        cache.set("core:a", "two");
        expect_equal("two", cache.get("core:a"), "overwritten value");
    });
    check("GET of a missing key returns nil", [] {
        Client cache(open_options());
        expect(!cache.get("core:never-written"), "expected nil for a missing key");
    });
    check("values are binary safe", [] {
        Client cache(open_options());
        std::string value;
        for (int index = 0; index < 256; index++) value.push_back(static_cast<char>(index));
        cache.set("core:binary", value);
        expect(cache.get("core:binary") == value, "binary value changed in the round trip");
    });
    check("DEL and EXISTS count keys", [] {
        Client cache(open_options());
        cache.set("core:d1", "x");
        cache.set("core:d2", "x");
        expect_equal(2, cache.exists({"core:d1", "core:d2", "core:d-missing"}), "EXISTS");
        expect_equal(2, cache.del({"core:d1", "core:d2", "core:d-missing"}), "DEL");
        expect_equal(0, cache.exists({"core:d1", "core:d2"}), "EXISTS after DEL");
    });
    check("MSET then MGET keeps request order and nil for missing", [] {
        Client cache(open_options());
        cache.mset({{"core:m1", "v1"}, {"core:m2", "v2"}});
        auto found = cache.mget({"core:m2", "core:m-missing", "core:m1"});
        expect_equal("v2", found.at(0), "first");
        expect(!found.at(1), "missing key should be nil");
        expect_equal("v1", found.at(2), "third");
    });
    check("TTL is -1 for persistent, -2 for absent, positive after SET EX", [] {
        Client cache(open_options());
        cache.set("core:persistent", "x");
        expect_equal(-1, cache.ttl("core:persistent"), "persistent TTL");
        expect_equal(-2, cache.ttl("core:ttl-missing"), "absent TTL");
        cache.set("core:expiring", "x", seconds(100));
        const long long ttl = cache.ttl("core:expiring");
        expect(ttl > 90 && ttl <= 100, "TTL after SET EX 100 was " + std::to_string(ttl));
    });
    check("EXPIRE sets a deadline on an existing key only", [] {
        Client cache(open_options());
        cache.set("core:expire", "x");
        expect(cache.expire("core:expire", seconds(50)), "EXPIRE on an existing key");
        const long long ttl = cache.ttl("core:expire");
        expect(ttl > 40 && ttl <= 50, "TTL after EXPIRE 50 was " + std::to_string(ttl));
        expect(!cache.expire("core:expire-missing", seconds(50)), "EXPIRE on a missing key");
    });
    check("a key with SET EX 1 is gone after it expires", [] {
        Client cache(open_options());
        cache.set("core:short", "x", seconds(1));
        expect_equal("x", cache.get("core:short"), "before expiry");
        pause(1300);
        expect(!cache.get("core:short"), "value still readable after its TTL");
    });
    check("an unsupported command is a typed error and the connection survives", [] {
        Client cache(open_options());
        expect_equal("ERR", expect_rejected([&] { cache.command({"LPUSH", "core:list", "x"}); }), "error code");
        cache.ping();
    });
}

void bounded_memory() {
    section("Bounded memory");
    check("an entry above the per-entry byte limit is rejected", [] {
        Client cache(open_options());
        expect_rejected([&] { cache.set("cap:huge", std::string(16384, 'x')); });
        expect(!cache.get("cap:huge"), "rejected entry must not be stored");
    });
    check("LRU eviction keeps the entry count at the limit and keeps recently read keys", [] {
        Client cache(open_options());
        cache.command({"FLUSHDB"});
        for (int index = 0; index < 200; index++) cache.set("cap:k" + std::to_string(index), "v");
        expect_equal(200, cache.command({"DBSIZE"}).integer, "DBSIZE at the limit");
        expect_equal("v", cache.get("cap:k0"), "touch the oldest key");
        for (int index = 0; index < 50; index++) cache.set("cap:extra" + std::to_string(index), "v");
        expect_equal(200, cache.command({"DBSIZE"}).integer, "DBSIZE after 50 more writes");
        expect(cache.get("cap:k0").has_value(), "recently read key was evicted");
        expect(!cache.get("cap:k1"), "least recently used key was not evicted");
        cache.command({"FLUSHDB"});
    });
}

// --------------------------------------------------------------- freshness

void fresh_and_stale() {
    section("Fresh and stale windows");
    check("an entry moves fresh -> stale -> miss as its windows pass", [] {
        Client cache(open_options());
        cache.put("fresh:a", "v1", policy(1, 2));
        Lease fresh = cache.lease("fresh:a");
        expect_equal("fresh", std::string(to_string(fresh.state)), "state inside TTL");
        expect_equal("v1", fresh.value, "fresh value");
        expect(fresh.expires_in > milliseconds(0) && fresh.expires_in <= milliseconds(1000), "fresh window out of range");
        pause(1200);
        expect_equal("v1", cache.get("fresh:a"), "GET while stale");
        expect_equal("stale_lease", std::string(to_string(cache.lease("fresh:a").state)), "state after TTL");
        pause(2000);
        expect(!cache.get("fresh:a"), "value survived past its stale window");
    });
    check("a stale read hands one caller a refresh lease; others keep getting stale", [] {
        Client first(open_options()), second(open_options());
        first.put("fresh:b", "old", policy(1, 30));
        pause(1200);
        Lease owner = first.lease("fresh:b");
        expect(owner.state == LeaseState::StaleLease, std::string("first stale reader got ") + to_string(owner.state));
        expect_equal("old", owner.value, "stale value for the lease owner");
        Lease follower = second.lease("fresh:b");
        expect(follower.state == LeaseState::Stale, std::string("second stale reader got ") + to_string(follower.state));
        expect_equal("old", follower.value, "stale value for the follower");
        first.put("fresh:b", "new", policy(60, 60), owner.token);
        Lease refreshed = second.lease("fresh:b");
        expect(refreshed.state == LeaseState::Fresh, "state after the refresh write was not fresh");
        expect_equal("new", refreshed.value, "refreshed value");
    });
}

void refresh_leases() {
    section("Refresh leases (stampede prevention)");
    check("on a miss the first caller gets the lease, the next is told to wait", [] {
        Client first(open_options()), second(open_options());
        Lease owner = first.lease("lease:a");
        expect(owner.state == LeaseState::Lease && !owner.token.empty(), "first caller did not get a lease token");
        Lease waiter = second.lease("lease:a");
        expect(waiter.state == LeaseState::Loading, std::string("second caller got ") + to_string(waiter.state));
        expect(waiter.retry_after > milliseconds(0), "loading should include a retry interval");
        first.put("lease:a", "loaded", policy(60, 60), owner.token);
        expect(second.lease("lease:a").state == LeaseState::Fresh, "state after the owner writes was not fresh");
    });
    check("a write with a wrong lease token is rejected and stores nothing", [] {
        Client cache(open_options());
        Lease owner = cache.lease("lease:b");
        expect_rejected([&] { cache.put("lease:b", "forged", policy(60, 60), "not-the-token"); });
        expect(!cache.get("lease:b"), "forged write must not be stored");
        cache.put("lease:b", "real", policy(60, 60), owner.token);
        expect_equal("real", cache.get("lease:b"), "write with the real token");
    });
    check("a lease token can be used for one write only", [] {
        Client cache(open_options());
        Lease owner = cache.lease("lease:c");
        cache.put("lease:c", "first", policy(60, 60), owner.token);
        expect_rejected([&] { cache.put("lease:c", "second", policy(60, 60), owner.token); });
        expect_equal("first", cache.get("lease:c"), "value after the rejected reuse");
    });
    check("an abandoned lease expires and another caller can take over", [] {
        Client first(open_options()), second(open_options());
        expect(first.lease("lease:d").state == LeaseState::Lease, "first caller did not get the lease");
        expect(second.lease("lease:d").state == LeaseState::Loading, "second caller was not told to wait");
        pause(2300);
        expect(second.lease("lease:d").state == LeaseState::Lease, "the abandoned lease did not expire");
    });
    check("40 concurrent callers on one missing key produce exactly one lease", [] {
        const int callers = 40;
        std::vector<std::unique_ptr<Client>> clients;
        for (int index = 0; index < callers; index++) {
            clients.push_back(std::make_unique<Client>(open_options()));
            clients.back()->ping();
        }
        std::atomic<bool> start{false};
        std::atomic<int> leases{0}, loading{0};
        std::vector<std::thread> threads;
        for (auto& client : clients) {
            threads.emplace_back([&, cache = client.get()] {
                while (!start) std::this_thread::yield();
                const LeaseState state = cache->lease("lease:stampede").state;
                if (state == LeaseState::Lease) leases++;
                if (state == LeaseState::Loading) loading++;
            });
        }
        start = true;
        for (auto& thread : threads) thread.join();
        expect_equal(1, leases.load(), "callers that received the lease");
        expect_equal(callers - 1, loading.load(), "callers told to wait");
    });
}

void tag_invalidation() {
    section("Tag invalidation");
    check("invalidating a tag removes exactly the entries carrying it", [] {
        Client cache(open_options());
        cache.put("tag:p1", "x", policy(60, 60, {"catalog", "product:1"}));
        cache.put("tag:p2", "x", policy(60, 60, {"catalog", "product:2"}));
        cache.put("tag:user", "x", policy(60, 60, {"users"}));
        cache.set("tag:untagged", "x");
        expect_equal(1, cache.invalidate({"product:1"}), "entries removed by product:1");
        expect(!cache.get("tag:p1"), "tag:p1 should be gone");
        expect(cache.get("tag:p2").has_value(), "tag:p2 should remain");
        expect_equal(1, cache.invalidate({"catalog"}), "entries removed by catalog");
        expect(cache.get("tag:user").has_value(), "tag:user should remain");
        expect(cache.get("tag:untagged").has_value(), "untagged key should remain");
        expect_equal(0, cache.invalidate({"catalog"}), "second invalidation of the same tag");
    });
    check("several tags in one call remove the union once", [] {
        Client cache(open_options());
        cache.put("tag:u1", "x", policy(60, 60, {"red"}));
        cache.put("tag:u2", "x", policy(60, 60, {"blue"}));
        cache.put("tag:u3", "x", policy(60, 60, {"red", "blue"}));
        expect_equal(3, cache.invalidate({"red", "blue"}), "entries removed by red+blue");
    });
}

// --------------------------------------------------------------------- SDK

void load_through() {
    section("SDK get_or_load");
    check("16 threads sharing one client run the loader once", [] {
        Client cache(open_options());
        std::atomic<int> loads{0}, correct{0};
        std::vector<std::thread> threads;
        for (int index = 0; index < 16; index++) {
            threads.emplace_back([&] {
                const auto loaded = cache.get_or_load("sdk:coalesce", [&] {
                    loads++;
                    pause(200);
                    return std::string("loaded");
                }, policy(60, 60));
                if (loaded.value == "loaded") correct++;
            });
        }
        for (auto& thread : threads) thread.join();
        expect_equal(16, correct.load(), "threads that received the loaded value");
        expect_equal(1, loads.load(), "loader invocations");
        Client other(open_options());
        const auto cached = other.get_or_load("sdk:coalesce", [] { return std::string("reloaded"); }, policy(60, 60));
        expect_equal("loaded", cached.value, "a second client reads the stored value");
        expect(cached.state == LoadState::Cached, "a second client should not load");
    });
    check("8 separate clients on one missing key run the loader once", [] {
        std::atomic<int> loads{0}, correct{0};
        std::vector<std::thread> threads;
        for (int index = 0; index < 8; index++) {
            threads.emplace_back([&] {
                Client cache(open_options());
                const auto loaded = cache.get_or_load("sdk:cross-client", [&] {
                    loads++;
                    pause(200);
                    return std::string("loaded");
                }, policy(60, 60));
                if (loaded.value == "loaded") correct++;
            });
        }
        for (auto& thread : threads) thread.join();
        expect_equal(8, correct.load(), "clients that received the loaded value");
        expect_equal(1, loads.load(), "loader invocations");
    });
    check("tag invalidation by another client forces the next load", [] {
        Client reader(open_options()), writer(open_options());
        int loads = 0;
        auto loader = [&] { return "v" + std::to_string(++loads); };
        const Policy tagged = policy(60, 60, {"sdk-tag"});
        expect_equal("v1", reader.get_or_load("sdk:invalidated", loader, tagged).value, "first load");
        expect_equal("v1", reader.get_or_load("sdk:invalidated", loader, tagged).value, "served from cache");
        expect_equal(1, writer.invalidate({"sdk-tag"}), "entries invalidated");
        expect_equal("v2", reader.get_or_load("sdk:invalidated", loader, tagged).value, "after invalidation");
    });
    check("a failing loader throws and caches nothing", [] {
        Client cache(open_options());
        bool raised = false;
        try {
            cache.get_or_load("sdk:failing", []() -> std::string { throw std::runtime_error("database down"); },
                              policy(60, 60));
        } catch (const megacache::Error&) {
            throw;
        } catch (const std::runtime_error&) {
            raised = true;
        }
        expect(raised, "loader failure was swallowed");
        expect(!cache.get("sdk:failing"), "a failed load must not store a value");
    });
    check("a failing refresh returns the stale value when stale_if_error is set", [] {
        Client cache(open_options());
        cache.put("sdk:stale", "old", policy(1, 30));
        pause(1200);
        const auto loaded = cache.get_or_load(
            "sdk:stale", []() -> std::string { throw std::runtime_error("database down"); }, policy(60, 60));
        expect_equal("old", loaded.value, "value returned while the loader fails");
        expect(loaded.state == LoadState::Stale, "the value should be reported as stale");
    });
}

// ------------------------------------------------------------------ origin

void origins() {
    section("Read-through HTTP origins");
    check("first fetch contacts the origin, the second is served from cache", [] {
        Client cache(open_options());
        const std::string first = cache.fetch("origin:p1", "catalog", "/v1/products/1");
        expect(has(first, "\"state\":\"refreshed\"") && has(first, "\"status_code\":200"), "first fetch: " + first);
        expect(origin_version_is(first, 1), "first fetch body: " + first);
        const std::string second = cache.fetch("origin:p1", "catalog", "/v1/products/1");
        expect(has(second, "\"state\":\"fresh\"") && origin_version_is(second, 1), "second fetch: " + second);
    });
    check("REFRESH bypasses the fresh value", [] {
        Client cache(open_options());
        const std::string forced = cache.fetch("origin:p1", "catalog", "/v1/products/1", true);
        expect(has(forced, "\"state\":\"refreshed\"") && origin_version_is(forced, 2), "forced fetch: " + forced);
    });
    check("20 concurrent fetches of one slow key reach the origin once", [] {
        const int callers = 20;
        std::vector<std::unique_ptr<Client>> clients;
        for (int index = 0; index < callers; index++) {
            clients.push_back(std::make_unique<Client>(open_options()));
            clients.back()->ping();
        }
        std::atomic<bool> start{false};
        std::atomic<int> first_version{0};
        std::vector<std::thread> threads;
        for (auto& client : clients) {
            threads.emplace_back([&, cache = client.get()] {
                while (!start) std::this_thread::yield();
                try {
                    if (origin_version_is(cache->fetch("origin:slow", "catalog", "/v1/slow/1"), 1)) first_version++;
                } catch (const megacache::Error&) {
                    // Counted as a caller that did not see the single origin response.
                }
            });
        }
        start = true;
        for (auto& thread : threads) thread.join();
        expect_equal(callers, first_version.load(), "callers that saw the single origin response");
    });
    check("a 404 is cached as a negative entry and reads as a miss", [] {
        Client cache(open_options());
        const std::string first = cache.fetch("origin:gone", "catalog", "/v1/missing/1");
        expect(has(first, "\"state\":\"negative\"") && has(first, "\"status_code\":404"), "first fetch: " + first);
        const std::string second = cache.fetch("origin:gone", "catalog", "/v1/missing/1");
        expect(has(second, "\"state\":\"negative\"") && has(second, "\"attempts\":0"), "second fetch: " + second);
        expect(!cache.get("origin:gone"), "a negative entry must look like a miss to GET");
    });
    check("an origin value is readable with GET and removable by the origin tag", [] {
        Client cache(open_options());
        cache.fetch("origin:tagged", "catalog", "/v1/products/tagged");
        expect(cache.get("origin:tagged").has_value(), "plain GET of an origin value");
        expect(cache.invalidate({"origin:catalog"}) >= 1, "origin tag should invalidate entries");
        expect(!cache.get("origin:tagged"), "origin entry should be gone");
    });
    check("stale-while-revalidate returns stale at once and refreshes in the background", [] {
        Client cache(open_options());
        expect(has(cache.fetch("origin:swr", "swr", "/swr/1"), "\"state\":\"refreshed\""), "first fetch was not refreshed");
        pause(1300);
        const std::string stale = cache.fetch("origin:swr", "swr", "/swr/1");
        expect(has(stale, "\"state\":\"stale\"") && origin_version_is(stale, 1), "fetch after TTL: " + stale);
        bool refreshed = false;
        for (int attempt = 0; attempt < 60 && !refreshed; attempt++) {
            pause(50);
            refreshed = origin_version_is(cache.fetch("origin:swr", "swr", "/swr/1"), 2);
        }
        expect(refreshed, "the background refresh never became visible");
    });
    check("stale-if-error serves the old value only while the origin fails", [] {
        Client cache(open_options());
        expect(has(cache.fetch("origin:sie", "sie", "/sie/1"), "\"state\":\"refreshed\""), "first fetch was not refreshed");
        pause(1300);
        const std::string stale = cache.fetch("origin:sie", "sie", "/sie/1");
        expect(has(stale, "\"state\":\"stale_if_error\"") && origin_version_is(stale, 1), "fetch while the origin fails: " + stale);
        const std::string recovered = cache.fetch("origin:sie", "sie", "/sie/1");
        expect(has(recovered, "\"state\":\"refreshed\"") && origin_version_is(recovered, 3), "fetch after recovery: " + recovered);
    });
    check("traceparent is forwarded to the origin", [] {
        Client cache(open_options());
        const std::string traced = cache.fetch("origin:traced", "catalog", "/v1/products/traced", false, kTraceparent);
        expect(has(traced, kTraceparent), "the origin did not receive the traceparent: " + traced);
    });
}

void origin_protection() {
    section("Origin protection");
    check("a transient failure is retried within the retry limit", [] {
        Client cache(open_options());
        const std::string result = cache.fetch("origin:retry", "retrying", "/retry/1");
        expect(has(result, "\"state\":\"refreshed\"") && has(result, "\"attempts\":3") && origin_version_is(result, 3),
               "fetch through the retrying origin: " + result);
    });
    check("the circuit breaker opens after repeated failures, then recovers", [] {
        Client cache(open_options());
        for (int attempt = 0; attempt < 3; attempt++) {
            expect_rejected([&] { cache.fetch("origin:flaky", "flaky", "/flaky/1"); });
        }
        // The origin would answer 200 now, so an error proves the breaker is open.
        expect_rejected([&] { cache.fetch("origin:flaky", "flaky", "/flaky/1"); });
        expect(!cache.get("origin:flaky"), "a failed fetch must not store a value");
        pause(1300);
        const std::string recovered = cache.fetch("origin:flaky", "flaky", "/flaky/1");
        expect(has(recovered, "\"state\":\"refreshed\"") && origin_version_is(recovered, 4), "half-open probe: " + recovered);
    });
    check("URLs, disallowed paths, dot segments and unknown origins are rejected", [] {
        Client cache(open_options());
        expect_rejected([&] { cache.fetch("ssrf:url", "catalog", "http://127.0.0.1/v1/x"); });
        expect_rejected([&] { cache.fetch("ssrf:prefix", "catalog", "/admin/secrets"); });
        expect_rejected([&] { cache.fetch("ssrf:dots", "catalog", "/v1/../admin/secrets"); });
        expect_rejected([&] { cache.fetch("ssrf:unknown", "not-configured", "/v1/x"); });
    });
}

// ------------------------------------------------------------------ events

void events() {
    section("Freshness events");
    check("a change event invalidates its keys and tags; a repeat is a duplicate", [] {
        Client cache(open_options());
        cache.set("product:7", "cached");
        cache.put("listing:shoes", "cached", policy(60, 60, {"category:shoes"}));
        cache.set("product:8", "untouched");
        const std::string processed = event(cache, "evt-1", 1, "7", "shoes");
        expect(has(processed, "\"outcome\":\"processed\""), "event outcome: " + processed);
        expect(!cache.get("product:7"), "the changed product should be invalidated");
        expect(!cache.get("listing:shoes"), "the tagged listing should be invalidated");
        expect_equal("untouched", cache.get("product:8"), "an unrelated product");
        cache.set("product:7", "recached");
        const std::string repeated = event(cache, "evt-1", 1, "7", "shoes");
        expect(has(repeated, "\"outcome\":\"duplicate\""), "repeated event outcome: " + repeated);
        expect_equal("recached", cache.get("product:7"), "value after the duplicate");
    });
    check("a dependency edge also invalidates the derived key", [] {
        Client cache(open_options());
        cache.set("product:42", "cached");
        cache.set("page:42", "cached");
        const std::string processed = event(cache, "evt-2", 2, "42", "books");
        expect(has(processed, "\"outcome\":\"processed\""), "event outcome: " + processed);
        expect(!cache.get("product:42"), "the product should be invalidated");
        expect(!cache.get("page:42"), "the dependent page should be invalidated");
    });
}

void operations() {
    section("Cluster view and intelligence");
    check("MC.STATUS reports three healthy logical nodes", [] {
        Client cache(open_options());
        const std::string status = cache.status();
        expect(has(status, "\"degraded\":false") && has(status, "\"healthy_nodes\":3"), "status: " + status);
    });
    check("MC.EXPLAIN describes a key without leaking its value", [] {
        Client cache(open_options());
        cache.put("intel:key", "TOP-SECRET-VALUE", policy(60, 60));
        cache.get("intel:key");
        const std::string explained = cache.command({"MC.EXPLAIN", "intel:key"}).text;
        expect(has(explained, "\"state\":\"fresh\""), "explain: " + explained);
        expect(!has(explained, "TOP-SECRET-VALUE"), "explain leaked the cached value");
    });
}

// ----------------------------------------------------------------- managed

void managed() {
    section("Authentication, permissions and tenants");
    check("missing and wrong credentials are refused; valid ones work", [] {
        Options anonymous_options;
        anonymous_options.port = managed_port;
        Client anonymous(anonymous_options);
        expect_equal("NOAUTH", expect_rejected([&] { anonymous.get("auth:key"); }), "error code without credentials");
        Client wrong(tenant("acme-admin", "not-the-password"));
        expect_equal("WRONGPASS", expect_rejected([&] { wrong.ping(); }), "error code for a wrong password");
        Client admin(tenant("acme-admin"));
        admin.set("auth:key", "ok");
        expect_equal("ok", admin.get("auth:key"), "authenticated round trip");
    });
    check("a read-only user can read but not write, delete or invalidate", [] {
        Client admin(tenant("acme-admin")), reader(tenant("acme-reader"));
        admin.put("perm:doc", "content", policy(60, 60, {"perm-tag"}));
        expect_equal("content", reader.get("perm:doc"), "read by the read-only user");
        expect_rejected([&] { reader.set("perm:doc", "changed"); });
        expect_rejected([&] { reader.del({"perm:doc"}); });
        expect_rejected([&] { reader.invalidate({"perm-tag"}); });
        expect_equal("content", admin.get("perm:doc"), "value after the refused writes");
    });
    check("a prefix-scoped user is confined to its key prefix", [] {
        Client admin(tenant("acme-admin")), scoped(tenant("acme-scoped"));
        admin.set("private:salary", "secret");
        scoped.set("public:page", "hello");
        expect_equal("hello", scoped.get("public:page"), "read inside the prefix");
        expect_rejected([&] { scoped.get("private:salary"); });
        expect_rejected([&] { scoped.set("private:salary", "overwritten"); });
        expect_equal("secret", admin.get("private:salary"), "value outside the prefix");
    });
    check("tenants have independent keys and tags", [] {
        Client acme(tenant("acme-admin")), globex(tenant("globex-admin"));
        acme.set("shared:key", "acme-value");
        expect(!globex.get("shared:key"), "globex can read a key acme wrote");
        globex.set("shared:key", "globex-value");
        expect_equal("acme-value", acme.get("shared:key"), "acme's value");
        acme.put("iso:a", "x", policy(60, 60, {"common-tag"}));
        globex.put("iso:g", "x", policy(60, 60, {"common-tag"}));
        expect_equal(1, acme.invalidate({"common-tag"}), "entries acme invalidated");
        expect(globex.get("iso:g").has_value(), "acme's invalidation removed a globex entry");
    });
    check("an operation-rate quota rejects the excess with a BUSY error", [] {
        Client throttled(tenant("throttled-admin"));
        std::string code;
        for (int attempt = 0; attempt < 40 && code.empty(); attempt++) {
            try {
                throttled.get("quota:rate");
            } catch (const CommandError& error) {
                code = error.code();
            }
        }
        expect(!code.empty(), "40 rapid operations were accepted against a burst quota of 5");
        expect_equal("BUSY", code, "error code");
    });
}

}  // namespace

int main() {
    const char* open_port = std::getenv("MEGACACHE_CHECK_PORT");
    const char* tenant_port = std::getenv("MEGACACHE_CHECK_MANAGED_PORT");
    if (open_port == nullptr || tenant_port == nullptr) {
        std::cerr << "run this through apps/feature-check/run.sh cpp\n";
        return 2;
    }
    port = std::atoi(open_port);
    managed_port = std::atoi(tenant_port);
    std::cout << "MegaCache feature check (C++ SDK)\n";
    core_commands();
    bounded_memory();
    fresh_and_stale();
    refresh_leases();
    tag_invalidation();
    load_through();
    origins();
    origin_protection();
    events();
    operations();
    managed();
    std::cout << "\n" << passed << " passed, " << failures.size() << " failed\n";
    for (const std::string& failure : failures) std::cout << "  - " << failure << "\n";
    return failures.empty() ? 0 : 1;
}
