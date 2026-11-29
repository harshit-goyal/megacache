// MegaCache feature check through the C# SDK.
//
// Run it with apps/feature-check/run.sh csharp; the harness supplies the
// servers described in apps/feature-check/harness.py.
using System.Text;
using System.Text.Json;
using MegaCache;

internal static class FeatureCheck
{
    private const string Traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    private static string _host = "";
    private static int _port;
    private static int _managedPort;
    private static int _passed;
    private static readonly List<string> Failures = new();
    private static readonly CachePolicy Minute = Policy(60, 60);

    // --------------------------------------------------------- reporting

    private sealed class CheckFailed : Exception
    {
        public CheckFailed(string message) : base(message) { }
    }

    private static void Section(string name) => Console.WriteLine("\n" + name);

    private static void Check(string name, Action body)
    {
        try
        {
            body();
            _passed++;
            Console.WriteLine("  PASS  " + name);
        }
        catch (Exception error) // a check failure must not stop the run
        {
            string reason = error is CheckFailed ? error.Message : error.GetType().Name + ": " + error.Message;
            Failures.Add(name + ": " + reason);
            Console.WriteLine("  FAIL  " + name);
            Console.WriteLine("        " + reason);
        }
    }

    private static void Expect(bool condition, string message)
    {
        if (!condition) throw new CheckFailed(message);
    }

    private static void Equal<T>(T expected, T actual, string what) =>
        Expect(EqualityComparer<T>.Default.Equals(expected, actual), $"{what}: expected <{expected}> but was <{actual}>");

    /// <summary>The server must answer the action with a command error.</summary>
    private static CommandException Rejected(Action action)
    {
        try
        {
            action();
        }
        catch (CommandException error)
        {
            return error;
        }
        throw new CheckFailed("expected the server to reject the command, but it succeeded");
    }

    // ----------------------------------------------------------- helpers

    private static MegaCacheClient Open() => new(_host, _port);

    private static MegaCacheClient Tenant(string username, string? password = null) => new(new MegaCacheOptions
    {
        Host = _host, Port = _managedPort, Username = username, Password = password ?? "pw-" + username,
    });

    private static CachePolicy Policy(int ttlSeconds, int staleSeconds, params string[] tags) => new()
    {
        Ttl = TimeSpan.FromSeconds(ttlSeconds), Stale = TimeSpan.FromSeconds(staleSeconds), Tags = tags,
    };

    private static CachePolicy Tagged(params string[] tags) => Policy(60, 60, tags);

    private static string Text(byte[]? value) => value == null ? "(missing)" : Encoding.UTF8.GetString(value);

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    private static void Pause(double seconds) => Thread.Sleep(TimeSpan.FromSeconds(seconds));

    private static JsonElement Body(FetchResult result)
    {
        Expect(result.Value != null, "the fetch result has no value");
        using JsonDocument document = JsonDocument.Parse(result.Value!);
        return document.RootElement.Clone();
    }

    private static int Version(FetchResult result) => Body(result).GetProperty("version").GetInt32();

    private static string Event(MegaCacheClient cache, string id, int position, string product, string category)
    {
        string request = JsonSerializer.Serialize(new Dictionary<string, object>
        {
            ["event_id"] = id, ["source"] = "postgres", ["stream"] = "slot", ["position"] = position,
            ["operation"] = "update",
            ["payload"] = new Dictionary<string, string> { ["id"] = product, ["category"] = category },
        });
        using JsonDocument reply = JsonDocument.Parse((byte[])cache.Command("MC.EVENT", request)!);
        return reply.RootElement.GetProperty("outcome").GetString()!;
    }

    /// <summary>
    /// Runs the action once per caller, all released at the same moment, each
    /// with its own connection, and returns what they produced.
    /// </summary>
    private static List<T> Together<T>(int callers, Func<MegaCacheClient, T> action)
    {
        var clients = Enumerable.Range(0, callers).Select(_ => Open()).ToList();
        clients.ForEach(client => client.Ping());
        var results = new List<T>();
        var problems = new List<Exception>();
        using var start = new ManualResetEventSlim(false);
        var threads = clients.Select(client => new Thread(() =>
        {
            start.Wait();
            try
            {
                T result = action(client);
                lock (results) results.Add(result);
            }
            catch (Exception error)
            {
                lock (problems) problems.Add(error);
            }
        })).ToList();
        threads.ForEach(thread => thread.Start());
        start.Set();
        threads.ForEach(thread => thread.Join());
        clients.ForEach(client => client.Dispose());
        if (problems.Count > 0) throw problems[0];
        return results;
    }

    // -------------------------------------------------------------- core

    private static void CoreCommands()
    {
        Section("Core cache commands");
        Check("PING answers PONG", () =>
        {
            using var cache = Open();
            Equal("PONG", cache.Ping(), "PING");
        });
        Check("SET then GET returns the value; overwrite replaces it", () =>
        {
            using var cache = Open();
            cache.Set("core:a", "one");
            Equal("one", cache.GetString("core:a"), "first value");
            cache.Set("core:a", "two");
            Equal("two", cache.GetString("core:a"), "overwritten value");
        });
        Check("GET of a missing key returns null", () =>
        {
            using var cache = Open();
            Expect(cache.Get("core:never-written") == null, "expected null for a missing key");
        });
        Check("values are binary safe", () =>
        {
            using var cache = Open();
            byte[] binary = Enumerable.Range(0, 256).Select(index => (byte)index).ToArray();
            cache.Set("core:binary", binary);
            Expect(binary.SequenceEqual(cache.Get("core:binary") ?? Array.Empty<byte>()), "binary value changed in a round trip");
        });
        Check("DEL and EXISTS count keys", () =>
        {
            using var cache = Open();
            cache.Set("core:d1", "x");
            cache.Set("core:d2", "x");
            Equal(2, cache.Exists("core:d1", "core:d2", "core:d-missing"), "EXISTS");
            Equal(2, cache.Delete("core:d1", "core:d2", "core:d-missing"), "DEL");
            Equal(0, cache.Exists("core:d1", "core:d2"), "EXISTS after DEL");
        });
        Check("MSET then MGET keeps request order and null for missing", () =>
        {
            using var cache = Open();
            cache.MSet(new Dictionary<string, byte[]> { ["core:m1"] = Bytes("v1"), ["core:m2"] = Bytes("v2") });
            byte[]?[] values = cache.MGet("core:m2", "core:m-missing", "core:m1");
            Equal("v2,(missing),v1", string.Join(",", values.Select(Text)), "MGET");
        });
        Check("TTL is -1 for persistent, -2 for absent, positive after SET EX", () =>
        {
            using var cache = Open();
            cache.Set("core:persistent", "x");
            Equal(-1, cache.Ttl("core:persistent"), "persistent TTL");
            Equal(-2, cache.Ttl("core:ttl-missing"), "absent TTL");
            cache.Set("core:expiring", "x", TimeSpan.FromSeconds(100));
            long remaining = cache.Ttl("core:expiring");
            Expect(remaining is > 90 and <= 100, "TTL after SET EX 100 was " + remaining);
        });
        Check("EXPIRE sets a deadline on an existing key only", () =>
        {
            using var cache = Open();
            cache.Set("core:expire", "x");
            Expect(cache.Expire("core:expire", 50), "EXPIRE on an existing key");
            long remaining = cache.Ttl("core:expire");
            Expect(remaining is > 40 and <= 50, "TTL after EXPIRE 50 was " + remaining);
            Expect(!cache.Expire("core:expire-missing", 50), "EXPIRE on a missing key");
        });
        Check("a key with SET EX 1 is gone after it expires", () =>
        {
            using var cache = Open();
            cache.Set("core:short", "x", TimeSpan.FromSeconds(1));
            Equal("x", cache.GetString("core:short"), "before expiry");
            Pause(1.3);
            Expect(cache.Get("core:short") == null, "value still readable after its TTL");
        });
        Check("an unsupported command is a typed error and the connection survives", () =>
        {
            using var cache = Open();
            Equal("ERR", Rejected(() => cache.Command("LPUSH", "core:list", "x")).Code, "error code");
            Equal("PONG", cache.Ping(), "connection still usable after an error");
        });
    }

    private static void BoundedMemory()
    {
        Section("Bounded memory");
        Check("an entry above the per-entry byte limit is rejected", () =>
        {
            using var cache = Open();
            Rejected(() => cache.Set("cap:huge", new string('x', 16384)));
            Expect(cache.Get("cap:huge") == null, "rejected entry must not be stored");
        });
        Check("LRU eviction keeps the entry count at the limit and keeps recently read keys", () =>
        {
            using var cache = Open();
            cache.Command("FLUSHDB");
            for (int index = 0; index < 200; index++) cache.Set("cap:k" + index, "v");
            Equal(200L, cache.Command("DBSIZE"), "DBSIZE at the limit");
            Equal("v", cache.GetString("cap:k0"), "touch the oldest key");
            for (int index = 0; index < 50; index++) cache.Set("cap:extra" + index, "v");
            Equal(200L, cache.Command("DBSIZE"), "DBSIZE after 50 more writes");
            Expect(cache.Get("cap:k0") != null, "recently read key was evicted");
            Expect(cache.Get("cap:k1") == null, "least recently used key was not evicted");
            cache.Command("FLUSHDB");
        });
    }

    // --------------------------------------------------------- freshness

    private static void FreshAndStale()
    {
        Section("Fresh and stale windows");
        Check("an entry moves fresh -> stale -> miss as its windows pass", () =>
        {
            using var cache = Open();
            cache.Put("fresh:a", "v1", Policy(1, 2));
            LeaseResult fresh = cache.Lease("fresh:a");
            Equal("fresh", fresh.State, "state inside TTL");
            Equal("v1", Text(fresh.Value), "fresh value");
            Pause(1.2);
            Equal("v1", cache.GetString("fresh:a"), "GET while stale");
            Equal("stale_lease", cache.Lease("fresh:a").State, "state after TTL");
            Pause(2.0);
            Expect(cache.Get("fresh:a") == null, "value survived past its stale window");
        });
        Check("a stale read hands one caller a refresh lease; others keep getting stale", () =>
        {
            using var first = Open();
            using var second = Open();
            first.Put("fresh:b", "old", Policy(1, 30));
            Pause(1.2);
            LeaseResult owner = first.Lease("fresh:b");
            Equal("stale_lease", owner.State, "first stale reader");
            Equal("old", Text(owner.Value), "stale value for the lease owner");
            LeaseResult follower = second.Lease("fresh:b");
            Equal("stale", follower.State, "second stale reader");
            Equal("old", Text(follower.Value), "stale value for the follower");
            first.Put("fresh:b", "new", Minute, owner.LeaseToken);
            LeaseResult refreshed = second.Lease("fresh:b");
            Equal("fresh", refreshed.State, "state after the refresh write");
            Equal("new", Text(refreshed.Value), "refreshed value");
        });
    }

    private static void RefreshLeases()
    {
        Section("Refresh leases (stampede prevention)");
        Check("on a miss the first caller gets the lease, the next is told to wait", () =>
        {
            using var first = Open();
            using var second = Open();
            LeaseResult owner = first.Lease("lease:a");
            Equal("lease", owner.State, "first caller");
            Expect(!string.IsNullOrEmpty(owner.LeaseToken), "lease token missing");
            LeaseResult waiter = second.Lease("lease:a");
            Equal("loading", waiter.State, "second caller");
            Expect(waiter.RetryAfter > TimeSpan.Zero, "loading should include a retry interval");
            first.Put("lease:a", "loaded", Minute, owner.LeaseToken);
            Equal("fresh", second.Lease("lease:a").State, "after the owner writes");
        });
        Check("a write with a wrong lease token is rejected and stores nothing", () =>
        {
            using var cache = Open();
            LeaseResult owner = cache.Lease("lease:b");
            Rejected(() => cache.Put("lease:b", "forged", Minute, "not-the-token"));
            Expect(cache.Get("lease:b") == null, "forged write must not be stored");
            cache.Put("lease:b", "real", Minute, owner.LeaseToken);
            Equal("real", cache.GetString("lease:b"), "write with the real token");
        });
        Check("a lease token can be used for one write only", () =>
        {
            using var cache = Open();
            LeaseResult owner = cache.Lease("lease:c");
            cache.Put("lease:c", "first", Minute, owner.LeaseToken);
            Rejected(() => cache.Put("lease:c", "second", Minute, owner.LeaseToken));
            Equal("first", cache.GetString("lease:c"), "value after the rejected reuse");
        });
        Check("an abandoned lease expires and another caller can take over", () =>
        {
            using var first = Open();
            using var second = Open();
            Equal("lease", first.Lease("lease:d").State, "first caller");
            Equal("loading", second.Lease("lease:d").State, "second caller while the lease is live");
            Pause(2.3);
            Equal("lease", second.Lease("lease:d").State, "second caller after the lease expired");
        });
        Check("40 concurrent callers on one missing key produce exactly one lease", () =>
        {
            List<string> states = Together(40, cache => cache.Lease("lease:stampede").State);
            Equal(1, states.Count(state => state == "lease"), "callers that received the lease");
            Equal(39, states.Count(state => state == "loading"), "callers told to wait");
        });
    }

    private static void TagInvalidation()
    {
        Section("Tag invalidation");
        Check("invalidating a tag removes exactly the entries carrying it", () =>
        {
            using var cache = Open();
            cache.Put("tag:p1", "x", Tagged("catalog", "product:1"));
            cache.Put("tag:p2", "x", Tagged("catalog", "product:2"));
            cache.Put("tag:user", "x", Tagged("users"));
            cache.Set("tag:untagged", "x");
            Equal(1, cache.Invalidate("product:1"), "entries removed by product:1");
            Expect(cache.Get("tag:p1") == null, "tag:p1 should be gone");
            Expect(cache.Get("tag:p2") != null, "tag:p2 should remain");
            Equal(1, cache.Invalidate("catalog"), "entries removed by catalog");
            Expect(cache.Get("tag:user") != null, "tag:user should remain");
            Expect(cache.Get("tag:untagged") != null, "untagged key should remain");
            Equal(0, cache.Invalidate("catalog"), "second invalidation of the same tag");
        });
        Check("several tags in one call remove the union once", () =>
        {
            using var cache = Open();
            cache.Put("tag:u1", "x", Tagged("red"));
            cache.Put("tag:u2", "x", Tagged("blue"));
            cache.Put("tag:u3", "x", Tagged("red", "blue"));
            Equal(3, cache.Invalidate("red", "blue"), "entries removed by red+blue");
        });
    }

    // --------------------------------------------------------------- SDK

    private static void LoadThrough()
    {
        Section("SDK GetOrLoad");
        Check("concurrent callers on one key run the loader once", () =>
        {
            int loads = 0;
            byte[] Loader()
            {
                Interlocked.Increment(ref loads);
                Pause(0.2);
                return Bytes("loaded");
            }
            using var cache = Open();
            var results = new List<string>();
            var threads = Enumerable.Range(0, 16).Select(_ => new Thread(() =>
            {
                string seen;
                try
                {
                    seen = cache.GetOrLoad("sdk:coalesce", Loader, Minute).Text;
                }
                catch (Exception error)
                {
                    seen = error.Message;
                }
                lock (results) results.Add(seen);
            })).ToList();
            threads.ForEach(thread => thread.Start());
            threads.ForEach(thread => thread.Join());
            Equal(16, results.Count(seen => seen == "loaded"), "threads that received the loaded value");
            Equal(1, loads, "loader invocations");
            using var other = Open();
            Equal("loaded", other.GetOrLoad("sdk:coalesce", () => Bytes("reloaded"), Minute).Text,
                "a second client reads the stored value");
        });
        Check("tag invalidation by another client forces the next load", () =>
        {
            int loads = 0;
            byte[] Loader() => Bytes("v" + ++loads);
            CachePolicy tagged = Tagged("sdk-tag");
            using var reader = Open();
            using var writer = Open();
            Equal("v1", reader.GetOrLoad("sdk:invalidated", Loader, tagged).Text, "first load");
            Equal("v1", reader.GetOrLoad("sdk:invalidated", Loader, tagged).Text, "served from cache");
            Equal(1, writer.Invalidate("sdk-tag"), "entries invalidated");
            Equal("v2", reader.GetOrLoad("sdk:invalidated", Loader, tagged).Text, "after invalidation");
        });
        Check("a failing loader throws and caches nothing", () =>
        {
            using var cache = Open();
            try
            {
                cache.GetOrLoad("sdk:failing", () => throw new InvalidOperationException("database down"), Minute);
                throw new CheckFailed("loader failure was swallowed");
            }
            catch (InvalidOperationException)
            {
            }
            Expect(cache.Get("sdk:failing") == null, "a failed load must not store a value");
            Equal("ok", cache.GetOrLoad("sdk:failing", () => Bytes("ok"), Minute).Text, "next load");
        });
        Check("StaleIfError returns the stale value when the loader fails", () =>
        {
            using var cache = Open();
            cache.Put("sdk:stale", "old", Policy(1, 30));
            Pause(1.2);
            var policy = new CachePolicy { StaleIfError = true };
            CachedValue served = cache.GetOrLoad("sdk:stale", () => throw new InvalidOperationException("database down"), policy);
            Equal("stale_if_error", served.State, "state");
            Equal("old", served.Text, "value");
        });
    }

    // ------------------------------------------------------------ origin

    private static void Origins()
    {
        Section("Read-through HTTP origins");
        Check("first fetch contacts the origin, the second is served from cache", () =>
        {
            using var cache = Open();
            FetchResult first = cache.Fetch("origin:p1", "catalog", "/v1/products/1");
            Equal("refreshed", first.State, "first fetch state");
            Equal(200, first.StatusCode, "origin status");
            Equal(1, Version(first), "origin requests after the first fetch");
            FetchResult second = cache.Fetch("origin:p1", "catalog", "/v1/products/1");
            Equal("fresh", second.State, "second fetch state");
            Equal(1, Version(second), "origin requests after the second fetch");
        });
        Check("REFRESH bypasses the fresh value", () =>
        {
            using var cache = Open();
            FetchResult forced = cache.Fetch("origin:p1", "catalog", "/v1/products/1", refresh: true);
            Equal("refreshed", forced.State, "forced fetch state");
            Equal(2, Version(forced), "origin requests after REFRESH");
        });
        Check("concurrent fetches of one slow key reach the origin once", () =>
        {
            List<int> versions = Together(20, cache => Version(cache.Fetch("origin:slow", "catalog", "/v1/slow/1")));
            Equal(20, versions.Count(version => version == 1), "callers that saw the single origin request");
        });
        Check("a 404 is cached as a negative entry and reads as a miss", () =>
        {
            using var cache = Open();
            FetchResult first = cache.Fetch("origin:gone", "catalog", "/v1/missing/1");
            Equal("negative", first.State, "first fetch state");
            Equal(404, first.StatusCode, "origin status");
            Equal("negative", cache.Fetch("origin:gone", "catalog", "/v1/missing/1").State, "second fetch");
            Expect(cache.Get("origin:gone") == null, "a negative entry must look like a miss to GET");
        });
        Check("an origin value is readable with GET and removable by the origin tag", () =>
        {
            using var cache = Open();
            cache.Fetch("origin:tagged", "catalog", "/v1/products/tagged");
            Expect(cache.Get("origin:tagged") != null, "plain GET of an origin value");
            Expect(cache.Invalidate("origin:catalog") >= 1, "origin tag should invalidate entries");
            Expect(cache.Get("origin:tagged") == null, "origin entry should be gone");
        });
        Check("stale-while-revalidate returns stale at once and refreshes in the background", () =>
        {
            using var cache = Open();
            Equal("refreshed", cache.Fetch("origin:swr", "swr", "/swr/1").State, "first fetch");
            Pause(1.3);
            FetchResult stale = cache.Fetch("origin:swr", "swr", "/swr/1");
            Equal("stale", stale.State, "fetch after TTL");
            Equal(1, Version(stale), "stale value version");
            DateTime deadline = DateTime.UtcNow.AddSeconds(3);
            while (Version(cache.Fetch("origin:swr", "swr", "/swr/1")) != 2)
            {
                Expect(DateTime.UtcNow < deadline, "the background refresh never became visible");
                Pause(0.05);
            }
        });
        Check("stale-if-error serves the old value only while the origin fails", () =>
        {
            using var cache = Open();
            Equal("refreshed", cache.Fetch("origin:sie", "sie", "/sie/1").State, "first fetch");
            Pause(1.3);
            FetchResult stale = cache.Fetch("origin:sie", "sie", "/sie/1");
            Equal("stale_if_error", stale.State, "fetch while the origin fails");
            Equal(1, Version(stale), "stale value version");
            FetchResult recovered = cache.Fetch("origin:sie", "sie", "/sie/1");
            Equal("refreshed", recovered.State, "fetch after recovery");
            Equal(3, Version(recovered), "recovered value version");
        });
        Check("traceparent is forwarded to the origin", () =>
        {
            using var cache = Open();
            FetchResult traced = cache.Fetch("origin:traced", "catalog", "/v1/products/traced", traceparent: Traceparent);
            Equal(Traceparent, Body(traced).GetProperty("traceparent").GetString(), "traceparent seen by the origin");
        });
    }

    private static void OriginProtection()
    {
        Section("Origin protection");
        Check("a transient failure is retried within the retry limit", () =>
        {
            using var cache = Open();
            FetchResult result = cache.Fetch("origin:retry", "retrying", "/retry/1");
            Equal("refreshed", result.State, "state after retries");
            Equal(3, result.Attempts, "attempts reported");
            Equal(3, Version(result), "origin requests");
        });
        Check("the circuit breaker opens after repeated failures, then recovers", () =>
        {
            using var cache = Open();
            for (int attempt = 0; attempt < 3; attempt++)
            {
                Rejected(() => cache.Fetch("origin:flaky", "flaky", "/flaky/1"));
            }
            // The origin would answer 200 now, so an error proves the breaker is open.
            Rejected(() => cache.Fetch("origin:flaky", "flaky", "/flaky/1"));
            Expect(cache.Get("origin:flaky") == null, "a failed fetch must not store a value");
            Pause(1.3);
            FetchResult recovered = cache.Fetch("origin:flaky", "flaky", "/flaky/1");
            Equal("refreshed", recovered.State, "half-open probe after the open period");
            Equal(4, Version(recovered), "origin requests including the probe");
        });
        Check("URLs, disallowed paths, dot segments and unknown origins are rejected", () =>
        {
            using var cache = Open();
            Rejected(() => cache.Fetch("ssrf:url", "catalog", "http://127.0.0.1/v1/x"));
            Rejected(() => cache.Fetch("ssrf:prefix", "catalog", "/admin/secrets"));
            Rejected(() => cache.Fetch("ssrf:dots", "catalog", "/v1/../admin/secrets"));
            Rejected(() => cache.Fetch("ssrf:unknown", "not-configured", "/v1/x"));
        });
    }

    // ------------------------------------------------------------ events

    private static void Events()
    {
        Section("Freshness events");
        Check("a change event invalidates its keys and tags; a repeat is a duplicate", () =>
        {
            using var cache = Open();
            cache.Set("product:7", "cached");
            cache.Put("listing:shoes", "cached", Tagged("category:shoes"));
            cache.Set("product:8", "untouched");
            Equal("processed", Event(cache, "evt-1", 1, "7", "shoes"), "event outcome");
            Expect(cache.Get("product:7") == null, "the changed product should be invalidated");
            Expect(cache.Get("listing:shoes") == null, "the tagged listing should be invalidated");
            Equal("untouched", cache.GetString("product:8"), "an unrelated product");
            cache.Set("product:7", "recached");
            Equal("duplicate", Event(cache, "evt-1", 1, "7", "shoes"), "repeated event");
            Equal("recached", cache.GetString("product:7"), "value after the duplicate");
        });
        Check("a dependency edge also invalidates the derived key", () =>
        {
            using var cache = Open();
            cache.Set("product:42", "cached");
            cache.Set("page:42", "cached");
            Equal("processed", Event(cache, "evt-2", 2, "42", "books"), "event outcome");
            Expect(cache.Get("product:42") == null, "the product should be invalidated");
            Expect(cache.Get("page:42") == null, "the dependent page should be invalidated");
        });
    }

    private static void Operations()
    {
        Section("Cluster view and intelligence");
        Check("MC.STATUS reports three healthy logical nodes", () =>
        {
            using var cache = Open();
            JsonElement document = cache.Status();
            Equal(false, document.GetProperty("degraded").GetBoolean(), "degraded flag");
            Equal(3, document.GetProperty("healthy_nodes").GetInt32(), "healthy nodes");
        });
        Check("MC.EXPLAIN describes a key without leaking its value", () =>
        {
            using var cache = Open();
            cache.Put("intel:key", "TOP-SECRET-VALUE", Minute);
            cache.Get("intel:key");
            string text = Text((byte[]?)cache.Command("MC.EXPLAIN", "intel:key"));
            using JsonDocument explained = JsonDocument.Parse(text);
            Equal("fresh", explained.RootElement.GetProperty("current").GetProperty("state").GetString(), "explained state");
            Expect(!text.Contains("TOP-SECRET-VALUE"), "explain leaked the cached value");
        });
    }

    // ----------------------------------------------------------- managed

    private static void Managed()
    {
        Section("Authentication, permissions and tenants");
        Check("missing and wrong credentials are refused; valid ones work", () =>
        {
            using var anonymous = new MegaCacheClient(_host, _managedPort);
            Equal("NOAUTH", Rejected(() => anonymous.Get("auth:key")).Code, "error code without credentials");
            using var wrong = Tenant("acme-admin", "not-the-password");
            Equal("WRONGPASS", Rejected(() => wrong.Ping()).Code, "error code for a wrong password");
            using var admin = Tenant("acme-admin");
            admin.Set("auth:key", "ok");
            Equal("ok", admin.GetString("auth:key"), "authenticated round trip");
        });
        Check("a read-only user can read but not write, delete or invalidate", () =>
        {
            using var admin = Tenant("acme-admin");
            using var reader = Tenant("acme-reader");
            admin.Put("perm:doc", "content", Tagged("perm-tag"));
            Equal("content", reader.GetString("perm:doc"), "read by the read-only user");
            Rejected(() => reader.Set("perm:doc", "changed"));
            Rejected(() => reader.Delete("perm:doc"));
            Rejected(() => reader.Invalidate("perm-tag"));
            Equal("content", admin.GetString("perm:doc"), "value after the refused writes");
        });
        Check("a prefix-scoped user is confined to its key prefix", () =>
        {
            using var admin = Tenant("acme-admin");
            using var scoped = Tenant("acme-scoped");
            admin.Set("private:salary", "secret");
            scoped.Set("public:page", "hello");
            Equal("hello", scoped.GetString("public:page"), "read inside the prefix");
            Rejected(() => scoped.Get("private:salary"));
            Rejected(() => scoped.Set("private:salary", "overwritten"));
            Equal("secret", admin.GetString("private:salary"), "value outside the prefix");
        });
        Check("tenants have independent keys and tags", () =>
        {
            using var acme = Tenant("acme-admin");
            using var globex = Tenant("globex-admin");
            acme.Set("shared:key", "acme-value");
            Expect(globex.Get("shared:key") == null, "globex can read a key acme wrote");
            globex.Set("shared:key", "globex-value");
            Equal("acme-value", acme.GetString("shared:key"), "acme's value");
            acme.Put("iso:a", "x", Tagged("common-tag"));
            globex.Put("iso:g", "x", Tagged("common-tag"));
            Equal(1, acme.Invalidate("common-tag"), "entries acme invalidated");
            Expect(globex.Get("iso:g") != null, "acme's invalidation removed a globex entry");
        });
        Check("an operation-rate quota rejects the excess with a BUSY error", () =>
        {
            using var throttled = Tenant("throttled-admin");
            CommandException? refusal = null;
            for (int attempt = 0; attempt < 40 && refusal == null; attempt++)
            {
                try
                {
                    throttled.Get("quota:rate");
                }
                catch (CommandException error)
                {
                    refusal = error;
                }
            }
            Expect(refusal != null, "40 rapid operations were accepted against a burst quota of 5");
            Equal("BUSY", refusal!.Code, "error code");
        });
    }

    private static int Main()
    {
        string? host = Environment.GetEnvironmentVariable("MEGACACHE_CHECK_HOST");
        if (host == null
            || !int.TryParse(Environment.GetEnvironmentVariable("MEGACACHE_CHECK_PORT"), out _port)
            || !int.TryParse(Environment.GetEnvironmentVariable("MEGACACHE_CHECK_MANAGED_PORT"), out _managedPort))
        {
            Console.Error.WriteLine("run this through apps/feature-check/run.sh csharp");
            return 2;
        }
        _host = host;
        Console.WriteLine("MegaCache feature check (C# SDK)");
        CoreCommands();
        BoundedMemory();
        FreshAndStale();
        RefreshLeases();
        TagInvalidation();
        LoadThrough();
        Origins();
        OriginProtection();
        Events();
        Operations();
        Managed();
        Console.WriteLine($"\n{_passed} passed, {Failures.Count} failed");
        foreach (string failure in Failures) Console.WriteLine("  - " + failure);
        return Failures.Count > 0 ? 1 : 0;
    }
}
