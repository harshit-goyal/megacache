// C# SDK conformance test. Run it with:
//
//     python3 conformance/run.py --sdk csharp
//
// It uses the language-neutral values in conformance/fixtures/commands.tsv.
using System.Text;
using System.Text.Json;
using MegaCache;

string? host = Environment.GetEnvironmentVariable("MEGACACHE_CONFORMANCE_HOST");
string? port = Environment.GetEnvironmentVariable("MEGACACHE_CONFORMANCE_PORT");
string? fixtures = Environment.GetEnvironmentVariable("MEGACACHE_FIXTURES");
if (host == null || port == null || fixtures == null)
{
    Console.Error.WriteLine("run this through conformance/run.py --sdk csharp");
    return 2;
}

Dictionary<string, string> fixture = File.ReadAllLines(fixtures)
    .Where(line => line.Length > 0 && !line.StartsWith('#') && line.Contains('\t'))
    .Select(line => line.Split('\t', 2))
    .ToDictionary(parts => parts[0], parts => parts[1]);

void Check(bool condition, string what)
{
    if (!condition) throw new InvalidOperationException("C# SDK conformance failed: " + what);
}

var options = new MegaCacheOptions { Host = host, Port = int.Parse(port) };
using var client = new MegaCacheClient(options);
using var writer = new MegaCacheClient(options);
string key = fixture["key"], value = fixture["value"];
string secondKey = fixture["second_key"], secondValue = fixture["second_value"];
string tag = fixture["tag"], loadKey = fixture["l1_key"];

// Redis-style operations.
Check(client.Ping() == "PONG", "PING");
client.Set(key, value);
Check(client.GetString(key) == value, "GET");
client.MSet(new Dictionary<string, byte[]> { [secondKey] = Encoding.UTF8.GetBytes(secondValue) });
byte[]?[] found = client.MGet(key, secondKey, "conformance:absent");
Check(found.Length == 3 && Encoding.UTF8.GetString(found[0]!) == value
    && Encoding.UTF8.GetString(found[1]!) == secondValue && found[2] == null, "MGET");
Check(client.Exists(key, secondKey) == 2, "EXISTS");
Check(client.Expire(key, 30), "EXPIRE");
Check(client.Ttl(key) >= 0, "TTL");
Check(client.Delete(secondKey) == 1, "DEL");

// MegaCache operations.
var policy = new CachePolicy { Ttl = TimeSpan.FromSeconds(30), Stale = TimeSpan.FromSeconds(30), Tags = new[] { tag } };
client.Put(key, value, policy);
LeaseResult lease = client.Lease(key);
Check(lease.State == "fresh" && Encoding.UTF8.GetString(lease.Value!) == value, "MC.LEASE");
Check(lease.ExpiresIn > TimeSpan.Zero && lease.StaleFor > TimeSpan.Zero, "MC.LEASE windows");
client.Set(key + ":persistent", value);
Check(client.Lease(key + ":persistent").ExpiresIn == null, "MC.LEASE on an entry with no deadline");
Check(client.Invalidate(tag) == 1, "MC.INVALIDATE");
Check(client.Get(key) == null, "GET after invalidation");
FetchResult fetched = client.Fetch(fixture["fetch_key"], fixture["origin"], fixture["path"], false, fixture["traceparent"]);
Check(fetched.Value == fixture["path"] && fetched.Origin == fixture["origin"], "MC.FETCH");
Check(client.Status().GetProperty("degraded").ValueKind == JsonValueKind.False, "MC.STATUS");

// Typed errors keep the connection usable.
try
{
    client.Command("NOT-A-COMMAND");
    Check(false, "an unknown command must fail");
}
catch (CommandException error)
{
    Check(error.Code == "ERR", "command error code");
}
Check(client.Ping() == "PONG", "PING after an error");

// GetOrLoad: one load, then the stored value, then another client's write.
int loads = 0;
byte[] Loader()
{
    loads++;
    return Encoding.UTF8.GetBytes("loaded");
}
var plain = new CachePolicy { Ttl = TimeSpan.FromSeconds(30), Stale = TimeSpan.FromSeconds(30) };
client.Delete(loadKey);
CachedValue loaded = client.GetOrLoad(loadKey, Loader, plain);
Check(loaded.State == "loaded" && loaded.Text == "loaded" && loads == 1, "first load");
loaded = client.GetOrLoad(loadKey, Loader, plain);
Check(loaded.State == "fresh" && loads == 1, "second call is served from cache");
writer.Set(loadKey, "external");
Check(client.GetOrLoad(loadKey, Loader, plain).Text == "external" && loads == 1, "fresh value avoids the loader");

// A connection that cannot be opened is a ConnectionException.
try
{
    using var unreachable = new MegaCacheClient(new MegaCacheOptions { Host = host, Port = 1, Timeout = TimeSpan.FromSeconds(2) });
    unreachable.Ping();
    Check(false, "connecting to a closed port must fail");
}
catch (ConnectionException)
{
}

Console.WriteLine("C# SDK conformance passed");
return 0;
