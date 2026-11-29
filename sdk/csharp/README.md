# MegaCache C# SDK 1.0

A dependency-free RESP2 client for .NET 8 and newer. It is one source file,
[`MegaCache.Client/MegaCacheClient.cs`](MegaCache.Client/MegaCacheClient.cs).
Reference the project, or copy the file into yours:

```bash
dotnet add reference path/to/sdk/csharp/MegaCache.Client/MegaCache.Client.csproj
```

```csharp
using MegaCache;

using var cache = new MegaCacheClient();          // 127.0.0.1:6380
var policy = new CachePolicy
{
    Ttl = TimeSpan.FromSeconds(60),
    Stale = TimeSpan.FromSeconds(300),
    Tags = new[] { "users" },
};

CachedValue user = cache.GetOrLoad("user:42", () => LoadUserFromDatabase(42), policy);
```

`MegaCacheClient` provides the Redis-style operations (`Ping`, `Get`,
`GetString`, `Set`, `MGet`, `MSet`, `Delete`, `Exists`, `Expire`, `Ttl`), the
MegaCache operations (`Put`, `Lease`, `Invalidate`, `Fetch`, `Status`),
`GetOrLoad`, and `Command` for any other command. Values are `byte[]`; a
missing key is `null`. `Set` and `Put` also accept a `string`, stored as UTF-8.

Failures throw a subclass of `MegaCacheException`: `ConnectionException`
(unreachable, dropped, or timed out), `ProtocolException`, or
`CommandException`, whose `Code` is the server's error code (`ERR`, `NOAUTH`,
`WRONGPASS`, `BUSY`, ...).

See [`examples/GetOrLoad`](examples/GetOrLoad/Program.cs) and the
[language guide](../../docs/sdk-guide.md#c-2).

## Options

```csharp
var cache = new MegaCacheClient(new MegaCacheOptions
{
    Host = "cache.internal",
    Port = 6380,
    Username = "alice",
    Password = "secret",
    Timeout = TimeSpan.FromSeconds(5),
    Tls = true,                       // TLS 1.2+, certificate and host name verified
    TlsCaFile = "/etc/ssl/my-ca.pem", // only for a private certificate authority
});
```

There is no option to skip certificate verification.

## Differences from the other SDKs

- **Synchronous.** Every method blocks. Call it from `Task.Run` if you need to
  keep an async context free.
- **No local (L1) cache.** Every read goes to the server, so a value removed
  by another client is never served from memory.
- **No trace-context provider hook.** Pass `traceparent` to each `Fetch` call.

## Threads

A client may be shared between threads; commands are sent one at a time on
its single connection. `GetOrLoad` runs one loader per key for all threads
sharing the client, and the server's refresh lease extends that to other
clients and processes. For parallel throughput, give each thread its own
client.

## Tests

```bash
python3 conformance/run.py --sdk csharp   # shared SDK conformance suite
apps/feature-check/run.sh csharp          # 45 end-to-end feature checks
```
