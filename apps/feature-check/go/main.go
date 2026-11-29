// MegaCache feature check through the Go SDK.
//
// Run it with apps/feature-check/run.sh go; the harness supplies the servers
// described in apps/feature-check/harness.py.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	megacache "github.com/harshit-goyal/megacache/sdk/go"
)

const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

var (
	host        = os.Getenv("MEGACACHE_CHECK_HOST")
	port        = os.Getenv("MEGACACHE_CHECK_PORT")
	managedPort = os.Getenv("MEGACACHE_CHECK_MANAGED_PORT")
	passed      int
	failures    []string
	minute      = megacache.CachePolicy{TTL: time.Minute, Stale: time.Minute}
)

// ------------------------------------------------------------- reporting

type failed string

func section(name string) { fmt.Println("\n" + name) }

// check runs one behavior. A failed expectation panics with a failed value,
// which is recorded here so the remaining checks still run.
func check(name string, body func()) {
	defer func() {
		problem := recover()
		if problem == nil {
			passed++
			fmt.Println("  PASS  " + name)
			return
		}
		reason := fmt.Sprint(problem)
		failures = append(failures, name+": "+reason)
		fmt.Println("  FAIL  " + name)
		fmt.Println("        " + reason)
	}()
	body()
}

func expect(condition bool, format string, arguments ...interface{}) {
	if !condition {
		panic(failed(fmt.Sprintf(format, arguments...)))
	}
}

func equal(expected, actual interface{}, what string) {
	expect(fmt.Sprint(expected) == fmt.Sprint(actual), "%s: expected <%v> but was <%v>", what, expected, actual)
}

func must(err error) {
	if err != nil {
		panic(failed("unexpected error: " + err.Error()))
	}
}

// rejected requires that the server answered with a command error.
func rejected(err error) *megacache.CommandError {
	var commandError *megacache.CommandError
	if err == nil {
		panic(failed("expected the server to reject the command, but it succeeded"))
	}
	if !errors.As(err, &commandError) {
		panic(failed("expected a command error but got: " + err.Error()))
	}
	return commandError
}

// --------------------------------------------------------------- clients

func connect(address, username, password string) *megacache.Client {
	client, err := megacache.New(megacache.Options{
		Address: address, Username: username, Password: password,
		// A zero interval means "one second"; one nanosecond polls on every read.
		InvalidationPoll: time.Nanosecond,
	})
	must(err)
	return client
}

func open() *megacache.Client { return connect(host+":"+port, "", "") }

func tenant(username string) *megacache.Client {
	return connect(host+":"+managedPort, username, "pw-"+username)
}

func set(cache *megacache.Client, key, value string) {
	must(cache.Set(key, []byte(value), 0))
}

func put(cache *megacache.Client, key, value string, policy megacache.CachePolicy, token string) {
	must(cache.Put(key, []byte(value), policy, token))
}

// get returns the value and whether the key exists.
func get(cache *megacache.Client, key string) (string, bool) {
	value, err := cache.Get(key)
	must(err)
	return string(value), value != nil
}

func value(cache *megacache.Client, key string) string {
	text, found := get(cache, key)
	expect(found, "key %s is missing", key)
	return text
}

func present(cache *megacache.Client, key string) bool {
	_, found := get(cache, key)
	return found
}

func lease(cache *megacache.Client, key string) megacache.LeaseResult {
	result, err := cache.Lease(key)
	must(err)
	return result
}

func fetch(cache *megacache.Client, key, origin, path string) megacache.FetchResult {
	result, err := cache.Fetch(key, origin, path, false, "")
	must(err)
	return result
}

func fetchFails(cache *megacache.Client, key, origin, path string) {
	_, err := cache.Fetch(key, origin, path, false, "")
	rejected(err)
}

func body(result megacache.FetchResult) map[string]interface{} {
	text, ok := result.Value.(string)
	expect(ok, "fetch value is not text: %v", result.Value)
	var document map[string]interface{}
	must(json.Unmarshal([]byte(text), &document))
	return document
}

func version(result megacache.FetchResult) int {
	number, ok := body(result)["version"].(float64)
	expect(ok, "origin body has no version")
	return int(number)
}

func status(result megacache.FetchResult) int {
	expect(result.StatusCode != nil, "fetch result has no status code")
	return *result.StatusCode
}

func tagged(tags ...string) megacache.CachePolicy {
	return megacache.CachePolicy{TTL: time.Minute, Stale: time.Minute, Tags: tags}
}

func invalidate(cache *megacache.Client, tags ...string) int {
	count, err := cache.Invalidate(tags...)
	must(err)
	return count
}

func event(cache *megacache.Client, id string, position int, product, category string) string {
	encoded, err := json.Marshal(map[string]interface{}{
		"event_id": id, "source": "postgres", "stream": "slot", "position": position,
		"operation": "update", "payload": map[string]string{"id": product, "category": category},
	})
	must(err)
	reply, err := cache.Command("MC.EVENT", string(encoded))
	must(err)
	var document map[string]interface{}
	must(json.Unmarshal(reply.([]byte), &document))
	return fmt.Sprint(document["outcome"])
}

// together runs the action once per caller, all released at the same moment,
// each with its own connection.
func together(callers int, action func(*megacache.Client)) {
	clients := make([]*megacache.Client, callers)
	for index := range clients {
		clients[index] = open()
		_, err := clients[index].Ping()
		must(err)
	}
	var problems []interface{}
	var mu sync.Mutex
	var group sync.WaitGroup
	start := make(chan struct{})
	for _, client := range clients {
		group.Add(1)
		go func(client *megacache.Client) {
			defer group.Done()
			defer func() {
				if problem := recover(); problem != nil {
					mu.Lock()
					problems = append(problems, problem)
					mu.Unlock()
				}
			}()
			<-start
			action(client)
		}(client)
	}
	close(start)
	group.Wait()
	for _, client := range clients {
		client.Close()
	}
	if len(problems) > 0 {
		panic(problems[0])
	}
}

// ------------------------------------------------------------------ core

func coreCommands() {
	section("Core cache commands")
	check("PING answers PONG", func() {
		cache := open()
		defer cache.Close()
		answer, err := cache.Ping()
		must(err)
		equal("PONG", answer, "PING")
	})
	check("SET then GET returns the value; overwrite replaces it", func() {
		cache := open()
		defer cache.Close()
		set(cache, "core:a", "one")
		equal("one", value(cache, "core:a"), "first value")
		set(cache, "core:a", "two")
		equal("two", value(cache, "core:a"), "overwritten value")
	})
	check("GET of a missing key returns nil", func() {
		cache := open()
		defer cache.Close()
		expect(!present(cache, "core:never-written"), "expected nil for a missing key")
	})
	check("values are binary safe", func() {
		cache := open()
		defer cache.Close()
		binary := make([]byte, 256)
		for index := range binary {
			binary[index] = byte(index)
		}
		must(cache.Set("core:binary", binary, 0))
		stored, err := cache.Get("core:binary")
		must(err)
		expect(string(stored) == string(binary), "binary value changed in a round trip")
	})
	check("DEL and EXISTS count keys", func() {
		cache := open()
		defer cache.Close()
		set(cache, "core:d1", "x")
		set(cache, "core:d2", "x")
		count, err := cache.Exists("core:d1", "core:d2", "core:d-missing")
		must(err)
		equal(2, count, "EXISTS")
		count, err = cache.Delete("core:d1", "core:d2", "core:d-missing")
		must(err)
		equal(2, count, "DEL")
		count, err = cache.Exists("core:d1", "core:d2")
		must(err)
		equal(0, count, "EXISTS after DEL")
	})
	check("MSET then MGET keeps request order and nil for missing", func() {
		cache := open()
		defer cache.Close()
		must(cache.MSet(map[string][]byte{"core:m1": []byte("v1"), "core:m2": []byte("v2")}))
		values, err := cache.MGet("core:m2", "core:m-missing", "core:m1")
		must(err)
		equal(3, len(values), "MGET length")
		equal("v2", string(values[0]), "first value")
		expect(values[1] == nil, "missing key should be nil")
		equal("v1", string(values[2]), "third value")
	})
	check("TTL is -1 for persistent, -2 for absent, positive after SET EX", func() {
		cache := open()
		defer cache.Close()
		set(cache, "core:persistent", "x")
		remaining, err := cache.TTL("core:persistent")
		must(err)
		equal(-1, remaining, "persistent TTL")
		remaining, err = cache.TTL("core:ttl-missing")
		must(err)
		equal(-2, remaining, "absent TTL")
		must(cache.Set("core:expiring", []byte("x"), 100*time.Second))
		remaining, err = cache.TTL("core:expiring")
		must(err)
		expect(remaining > 90 && remaining <= 100, "TTL after SET EX 100 was %d", remaining)
	})
	check("EXPIRE sets a deadline on an existing key only", func() {
		cache := open()
		defer cache.Close()
		set(cache, "core:expire", "x")
		changed, err := cache.Expire("core:expire", 50)
		must(err)
		expect(changed, "EXPIRE on an existing key")
		remaining, err := cache.TTL("core:expire")
		must(err)
		expect(remaining > 40 && remaining <= 50, "TTL after EXPIRE 50 was %d", remaining)
		changed, err = cache.Expire("core:expire-missing", 50)
		must(err)
		expect(!changed, "EXPIRE on a missing key")
	})
	check("a key with SET EX 1 is gone after it expires", func() {
		cache := open()
		defer cache.Close()
		must(cache.Set("core:short", []byte("x"), time.Second))
		equal("x", value(cache, "core:short"), "before expiry")
		time.Sleep(1300 * time.Millisecond)
		expect(!present(cache, "core:short"), "value still readable after its TTL")
	})
	check("an unsupported command is a typed error and the connection survives", func() {
		cache := open()
		defer cache.Close()
		_, err := cache.Command("LPUSH", "core:list", "x")
		equal("ERR", rejected(err).Code, "error code")
		answer, err := cache.Ping()
		must(err)
		equal("PONG", answer, "connection still usable after an error")
	})
}

func boundedMemory() {
	section("Bounded memory")
	check("an entry above the per-entry byte limit is rejected", func() {
		cache := open()
		defer cache.Close()
		rejected(cache.Set("cap:huge", []byte(strings.Repeat("x", 16384)), 0))
		expect(!present(cache, "cap:huge"), "rejected entry must not be stored")
	})
	check("LRU eviction keeps the entry count at the limit and keeps recently read keys", func() {
		cache := open()
		defer cache.Close()
		size := func() interface{} {
			count, err := cache.Command("DBSIZE")
			must(err)
			return count
		}
		_, err := cache.Command("FLUSHDB")
		must(err)
		for index := 0; index < 200; index++ {
			set(cache, fmt.Sprintf("cap:k%d", index), "v")
		}
		equal(200, size(), "DBSIZE at the limit")
		equal("v", value(cache, "cap:k0"), "touch the oldest key")
		for index := 0; index < 50; index++ {
			set(cache, fmt.Sprintf("cap:extra%d", index), "v")
		}
		equal(200, size(), "DBSIZE after 50 more writes")
		expect(present(cache, "cap:k0"), "recently read key was evicted")
		expect(!present(cache, "cap:k1"), "least recently used key was not evicted")
		_, err = cache.Command("FLUSHDB")
		must(err)
	})
}

// ------------------------------------------------------------- freshness

func freshAndStale() {
	section("Fresh and stale windows")
	check("an entry moves fresh -> stale -> miss as its windows pass", func() {
		cache := open()
		defer cache.Close()
		put(cache, "fresh:a", "v1", megacache.CachePolicy{TTL: time.Second, Stale: 2 * time.Second}, "")
		fresh := lease(cache, "fresh:a")
		equal("fresh", fresh.State, "state inside TTL")
		equal("v1", string(fresh.Value), "fresh value")
		time.Sleep(1200 * time.Millisecond)
		equal("v1", value(cache, "fresh:a"), "GET while stale")
		equal("stale_lease", lease(cache, "fresh:a").State, "state after TTL")
		time.Sleep(2 * time.Second)
		expect(!present(cache, "fresh:a"), "value survived past its stale window")
	})
	check("a stale read hands one caller a refresh lease; others keep getting stale", func() {
		first, second := open(), open()
		defer first.Close()
		defer second.Close()
		put(first, "fresh:b", "old", megacache.CachePolicy{TTL: time.Second, Stale: 30 * time.Second}, "")
		time.Sleep(1200 * time.Millisecond)
		owner := lease(first, "fresh:b")
		equal("stale_lease", owner.State, "first stale reader")
		equal("old", string(owner.Value), "stale value for the lease owner")
		follower := lease(second, "fresh:b")
		equal("stale", follower.State, "second stale reader")
		equal("old", string(follower.Value), "stale value for the follower")
		put(first, "fresh:b", "new", minute, owner.LeaseToken)
		refreshed := lease(second, "fresh:b")
		equal("fresh", refreshed.State, "state after the refresh write")
		equal("new", string(refreshed.Value), "refreshed value")
	})
}

func refreshLeases() {
	section("Refresh leases (stampede prevention)")
	check("on a miss the first caller gets the lease, the next is told to wait", func() {
		first, second := open(), open()
		defer first.Close()
		defer second.Close()
		owner := lease(first, "lease:a")
		equal("lease", owner.State, "first caller")
		expect(owner.LeaseToken != "", "lease token missing")
		waiter := lease(second, "lease:a")
		equal("loading", waiter.State, "second caller")
		expect(waiter.RetryAfter > 0, "loading should include a retry interval")
		put(first, "lease:a", "loaded", minute, owner.LeaseToken)
		equal("fresh", lease(second, "lease:a").State, "after the owner writes")
	})
	check("a write with a wrong lease token is rejected and stores nothing", func() {
		cache := open()
		defer cache.Close()
		owner := lease(cache, "lease:b")
		rejected(cache.Put("lease:b", []byte("forged"), minute, "not-the-token"))
		expect(!present(cache, "lease:b"), "forged write must not be stored")
		put(cache, "lease:b", "real", minute, owner.LeaseToken)
		equal("real", value(cache, "lease:b"), "write with the real token")
	})
	check("a lease token can be used for one write only", func() {
		cache := open()
		defer cache.Close()
		owner := lease(cache, "lease:c")
		put(cache, "lease:c", "first", minute, owner.LeaseToken)
		rejected(cache.Put("lease:c", []byte("second"), minute, owner.LeaseToken))
		equal("first", value(cache, "lease:c"), "value after the rejected reuse")
	})
	check("an abandoned lease expires and another caller can take over", func() {
		first, second := open(), open()
		defer first.Close()
		defer second.Close()
		equal("lease", lease(first, "lease:d").State, "first caller")
		equal("loading", lease(second, "lease:d").State, "second caller while the lease is live")
		time.Sleep(2300 * time.Millisecond)
		equal("lease", lease(second, "lease:d").State, "second caller after the lease expired")
	})
	check("40 concurrent callers on one missing key produce exactly one lease", func() {
		var owners, waiters int32
		together(40, func(cache *megacache.Client) {
			switch lease(cache, "lease:stampede").State {
			case "lease":
				atomic.AddInt32(&owners, 1)
			case "loading":
				atomic.AddInt32(&waiters, 1)
			}
		})
		equal(1, owners, "callers that received the lease")
		equal(39, waiters, "callers told to wait")
	})
}

func tagInvalidation() {
	section("Tag invalidation")
	check("invalidating a tag removes exactly the entries carrying it", func() {
		cache := open()
		defer cache.Close()
		put(cache, "tag:p1", "x", tagged("catalog", "product:1"), "")
		put(cache, "tag:p2", "x", tagged("catalog", "product:2"), "")
		put(cache, "tag:user", "x", tagged("users"), "")
		set(cache, "tag:untagged", "x")
		equal(1, invalidate(cache, "product:1"), "entries removed by product:1")
		expect(!present(cache, "tag:p1"), "tag:p1 should be gone")
		expect(present(cache, "tag:p2"), "tag:p2 should remain")
		equal(1, invalidate(cache, "catalog"), "entries removed by catalog")
		expect(present(cache, "tag:user"), "tag:user should remain")
		expect(present(cache, "tag:untagged"), "untagged key should remain")
		equal(0, invalidate(cache, "catalog"), "second invalidation of the same tag")
	})
	check("several tags in one call remove the union once", func() {
		cache := open()
		defer cache.Close()
		put(cache, "tag:u1", "x", tagged("red"), "")
		put(cache, "tag:u2", "x", tagged("blue"), "")
		put(cache, "tag:u3", "x", tagged("red", "blue"), "")
		equal(3, invalidate(cache, "red", "blue"), "entries removed by red+blue")
	})
}

// ------------------------------------------------------------------- SDK

func loadThrough() {
	section("SDK GetOrLoad")
	check("concurrent callers on one key run the loader once", func() {
		cache := open()
		defer cache.Close()
		var loads, wrong int32
		var group sync.WaitGroup
		for caller := 0; caller < 16; caller++ {
			group.Add(1)
			go func() {
				defer group.Done()
				loaded, err := cache.GetOrLoad("sdk:coalesce", func() ([]byte, error) {
					atomic.AddInt32(&loads, 1)
					time.Sleep(200 * time.Millisecond)
					return []byte("loaded"), nil
				}, minute)
				if err != nil || string(loaded.Value) != "loaded" {
					atomic.AddInt32(&wrong, 1)
				}
			}()
		}
		group.Wait()
		equal(0, wrong, "callers that did not receive the loaded value")
		equal(1, loads, "loader invocations")
		other := open()
		defer other.Close()
		loaded, err := other.GetOrLoad("sdk:coalesce", func() ([]byte, error) { return []byte("reloaded"), nil }, minute)
		must(err)
		equal("loaded", string(loaded.Value), "a second client reads the stored value")
	})
	check("tag invalidation by another client forces the next load", func() {
		reader, writer := open(), open()
		defer reader.Close()
		defer writer.Close()
		loads := 0
		load := func() string {
			loaded, err := reader.GetOrLoad("sdk:invalidated", func() ([]byte, error) {
				loads++
				return []byte(fmt.Sprintf("v%d", loads)), nil
			}, tagged("sdk-tag"))
			must(err)
			return string(loaded.Value)
		}
		equal("v1", load(), "first load")
		equal("v1", load(), "served from cache")
		equal(1, invalidate(writer, "sdk-tag"), "entries invalidated")
		equal("v2", load(), "after invalidation")
	})
	check("a failing loader returns its error and caches nothing", func() {
		cache := open()
		defer cache.Close()
		down := errors.New("database down")
		_, err := cache.GetOrLoad("sdk:failing", func() ([]byte, error) { return nil, down }, minute)
		expect(errors.Is(err, down), "loader failure was not returned: %v", err)
		expect(!present(cache, "sdk:failing"), "a failed load must not store a value")
		loaded, err := cache.GetOrLoad("sdk:failing", func() ([]byte, error) { return []byte("ok"), nil }, minute)
		must(err)
		equal("ok", string(loaded.Value), "next load")
	})
}

// ---------------------------------------------------------------- origin

func origins() {
	section("Read-through HTTP origins")
	check("first fetch contacts the origin, the second is served from cache", func() {
		cache := open()
		defer cache.Close()
		first := fetch(cache, "origin:p1", "catalog", "/v1/products/1")
		equal("refreshed", first.State, "first fetch state")
		equal(200, status(first), "origin status")
		equal(1, version(first), "origin requests after the first fetch")
		second := fetch(cache, "origin:p1", "catalog", "/v1/products/1")
		equal("fresh", second.State, "second fetch state")
		equal(1, version(second), "origin requests after the second fetch")
	})
	check("REFRESH bypasses the fresh value", func() {
		cache := open()
		defer cache.Close()
		forced, err := cache.Fetch("origin:p1", "catalog", "/v1/products/1", true, "")
		must(err)
		equal("refreshed", forced.State, "forced fetch state")
		equal(2, version(forced), "origin requests after REFRESH")
	})
	check("concurrent fetches of one slow key reach the origin once", func() {
		var repeated int32
		together(20, func(cache *megacache.Client) {
			if version(fetch(cache, "origin:slow", "catalog", "/v1/slow/1")) != 1 {
				atomic.AddInt32(&repeated, 1)
			}
		})
		equal(0, repeated, "callers that saw a second origin request")
	})
	check("a 404 is cached as a negative entry and reads as a miss", func() {
		cache := open()
		defer cache.Close()
		first := fetch(cache, "origin:gone", "catalog", "/v1/missing/1")
		equal("negative", first.State, "first fetch state")
		equal(404, status(first), "origin status")
		equal("negative", fetch(cache, "origin:gone", "catalog", "/v1/missing/1").State, "second fetch")
		expect(!present(cache, "origin:gone"), "a negative entry must look like a miss to GET")
	})
	check("an origin value is readable with GET and removable by the origin tag", func() {
		cache := open()
		defer cache.Close()
		fetch(cache, "origin:tagged", "catalog", "/v1/products/tagged")
		expect(present(cache, "origin:tagged"), "plain GET of an origin value")
		expect(invalidate(cache, "origin:catalog") >= 1, "origin tag should invalidate entries")
		expect(!present(cache, "origin:tagged"), "origin entry should be gone")
	})
	check("stale-while-revalidate returns stale at once and refreshes in the background", func() {
		cache := open()
		defer cache.Close()
		equal("refreshed", fetch(cache, "origin:swr", "swr", "/swr/1").State, "first fetch")
		time.Sleep(1300 * time.Millisecond)
		stale := fetch(cache, "origin:swr", "swr", "/swr/1")
		equal("stale", stale.State, "fetch after TTL")
		equal(1, version(stale), "stale value version")
		deadline := time.Now().Add(3 * time.Second)
		for version(fetch(cache, "origin:swr", "swr", "/swr/1")) != 2 {
			expect(time.Now().Before(deadline), "the background refresh never became visible")
			time.Sleep(50 * time.Millisecond)
		}
	})
	check("stale-if-error serves the old value only while the origin fails", func() {
		cache := open()
		defer cache.Close()
		equal("refreshed", fetch(cache, "origin:sie", "sie", "/sie/1").State, "first fetch")
		time.Sleep(1300 * time.Millisecond)
		stale := fetch(cache, "origin:sie", "sie", "/sie/1")
		equal("stale_if_error", stale.State, "fetch while the origin fails")
		equal(1, version(stale), "stale value version")
		recovered := fetch(cache, "origin:sie", "sie", "/sie/1")
		equal("refreshed", recovered.State, "fetch after recovery")
		equal(3, version(recovered), "recovered value version")
	})
	check("traceparent is forwarded to the origin", func() {
		cache := open()
		defer cache.Close()
		traced, err := cache.Fetch("origin:traced", "catalog", "/v1/products/traced", false, traceparent)
		must(err)
		equal(traceparent, body(traced)["traceparent"], "traceparent seen by the origin")
	})
}

func originProtection() {
	section("Origin protection")
	check("a transient failure is retried within the retry limit", func() {
		cache := open()
		defer cache.Close()
		result := fetch(cache, "origin:retry", "retrying", "/retry/1")
		equal("refreshed", result.State, "state after retries")
		equal(3, result.Attempts, "attempts reported")
		equal(3, version(result), "origin requests")
	})
	check("the circuit breaker opens after repeated failures, then recovers", func() {
		cache := open()
		defer cache.Close()
		for attempt := 0; attempt < 3; attempt++ {
			fetchFails(cache, "origin:flaky", "flaky", "/flaky/1")
		}
		// The origin would answer 200 now, so an error proves the breaker is open.
		fetchFails(cache, "origin:flaky", "flaky", "/flaky/1")
		expect(!present(cache, "origin:flaky"), "a failed fetch must not store a value")
		time.Sleep(1300 * time.Millisecond)
		recovered := fetch(cache, "origin:flaky", "flaky", "/flaky/1")
		equal("refreshed", recovered.State, "half-open probe after the open period")
		equal(4, version(recovered), "origin requests including the probe")
	})
	check("URLs, disallowed paths, dot segments and unknown origins are rejected", func() {
		cache := open()
		defer cache.Close()
		fetchFails(cache, "ssrf:url", "catalog", "http://127.0.0.1/v1/x")
		fetchFails(cache, "ssrf:prefix", "catalog", "/admin/secrets")
		fetchFails(cache, "ssrf:dots", "catalog", "/v1/../admin/secrets")
		fetchFails(cache, "ssrf:unknown", "not-configured", "/v1/x")
	})
}

// ---------------------------------------------------------------- events

func events() {
	section("Freshness events")
	check("a change event invalidates its keys and tags; a repeat is a duplicate", func() {
		cache := open()
		defer cache.Close()
		set(cache, "product:7", "cached")
		put(cache, "listing:shoes", "cached", tagged("category:shoes"), "")
		set(cache, "product:8", "untouched")
		equal("processed", event(cache, "evt-1", 1, "7", "shoes"), "event outcome")
		expect(!present(cache, "product:7"), "the changed product should be invalidated")
		expect(!present(cache, "listing:shoes"), "the tagged listing should be invalidated")
		equal("untouched", value(cache, "product:8"), "an unrelated product")
		set(cache, "product:7", "recached")
		equal("duplicate", event(cache, "evt-1", 1, "7", "shoes"), "repeated event")
		equal("recached", value(cache, "product:7"), "value after the duplicate")
	})
	check("a dependency edge also invalidates the derived key", func() {
		cache := open()
		defer cache.Close()
		set(cache, "product:42", "cached")
		set(cache, "page:42", "cached")
		equal("processed", event(cache, "evt-2", 2, "42", "books"), "event outcome")
		expect(!present(cache, "product:42"), "the product should be invalidated")
		expect(!present(cache, "page:42"), "the dependent page should be invalidated")
	})
}

func operations() {
	section("Cluster view and intelligence")
	check("MC.STATUS reports three healthy logical nodes", func() {
		cache := open()
		defer cache.Close()
		document, err := cache.Status()
		must(err)
		equal(false, document["degraded"], "degraded flag")
		equal(3, document["healthy_nodes"], "healthy nodes")
	})
	check("MC.EXPLAIN describes a key without leaking its value", func() {
		cache := open()
		defer cache.Close()
		put(cache, "intel:key", "TOP-SECRET-VALUE", minute, "")
		value(cache, "intel:key")
		reply, err := cache.Command("MC.EXPLAIN", "intel:key")
		must(err)
		text := string(reply.([]byte))
		var explained struct {
			Current struct {
				State string `json:"state"`
			} `json:"current"`
		}
		must(json.Unmarshal([]byte(text), &explained))
		equal("fresh", explained.Current.State, "explained state")
		expect(!strings.Contains(text, "TOP-SECRET-VALUE"), "explain leaked the cached value")
	})
}

// --------------------------------------------------------------- managed

func managed() {
	section("Authentication, permissions and tenants")
	check("missing and wrong credentials are refused; valid ones work", func() {
		anonymous := connect(host+":"+managedPort, "", "")
		defer anonymous.Close()
		_, err := anonymous.Get("auth:key")
		equal("NOAUTH", rejected(err).Code, "error code without credentials")
		wrong := connect(host+":"+managedPort, "acme-admin", "not-the-password")
		defer wrong.Close()
		_, err = wrong.Ping()
		equal("WRONGPASS", rejected(err).Code, "error code for a wrong password")
		admin := tenant("acme-admin")
		defer admin.Close()
		set(admin, "auth:key", "ok")
		equal("ok", value(admin, "auth:key"), "authenticated round trip")
	})
	check("a read-only user can read but not write, delete or invalidate", func() {
		admin, reader := tenant("acme-admin"), tenant("acme-reader")
		defer admin.Close()
		defer reader.Close()
		put(admin, "perm:doc", "content", tagged("perm-tag"), "")
		equal("content", value(reader, "perm:doc"), "read by the read-only user")
		rejected(reader.Set("perm:doc", []byte("changed"), 0))
		_, err := reader.Delete("perm:doc")
		rejected(err)
		_, err = reader.Invalidate("perm-tag")
		rejected(err)
		equal("content", value(admin, "perm:doc"), "value after the refused writes")
	})
	check("a prefix-scoped user is confined to its key prefix", func() {
		admin, scoped := tenant("acme-admin"), tenant("acme-scoped")
		defer admin.Close()
		defer scoped.Close()
		set(admin, "private:salary", "secret")
		set(scoped, "public:page", "hello")
		equal("hello", value(scoped, "public:page"), "read inside the prefix")
		_, err := scoped.Get("private:salary")
		rejected(err)
		rejected(scoped.Set("private:salary", []byte("overwritten"), 0))
		equal("secret", value(admin, "private:salary"), "value outside the prefix")
	})
	check("tenants have independent keys and tags", func() {
		acme, globex := tenant("acme-admin"), tenant("globex-admin")
		defer acme.Close()
		defer globex.Close()
		set(acme, "shared:key", "acme-value")
		expect(!present(globex, "shared:key"), "globex can read a key acme wrote")
		set(globex, "shared:key", "globex-value")
		equal("acme-value", value(acme, "shared:key"), "acme's value")
		put(acme, "iso:a", "x", tagged("common-tag"), "")
		put(globex, "iso:g", "x", tagged("common-tag"), "")
		equal(1, invalidate(acme, "common-tag"), "entries acme invalidated")
		expect(present(globex, "iso:g"), "acme's invalidation removed a globex entry")
	})
	check("an operation-rate quota rejects the excess with a BUSY error", func() {
		throttled := tenant("throttled-admin")
		defer throttled.Close()
		var refusal *megacache.CommandError
		for attempt := 0; attempt < 40 && refusal == nil; attempt++ {
			if _, err := throttled.Get("quota:rate"); err != nil {
				refusal = rejected(err)
			}
		}
		expect(refusal != nil, "40 rapid operations were accepted against a burst quota of 5")
		equal("BUSY", refusal.Code, "error code")
	})
}

func main() {
	if host == "" || port == "" || managedPort == "" {
		fmt.Fprintln(os.Stderr, "run this through apps/feature-check/run.sh go")
		os.Exit(2)
	}
	fmt.Println("MegaCache feature check (Go SDK)")
	coreCommands()
	boundedMemory()
	freshAndStale()
	refreshLeases()
	tagInvalidation()
	loadThrough()
	origins()
	originProtection()
	events()
	operations()
	managed()
	fmt.Printf("\n%d passed, %d failed\n", passed, len(failures))
	for _, failure := range failures {
		fmt.Println("  - " + failure)
	}
	if len(failures) > 0 {
		os.Exit(1)
	}
}
