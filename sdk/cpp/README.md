# MegaCache C++ SDK 1.0

A header-only, dependency-free RESP2 client in C++17 for POSIX systems
(Linux, macOS, BSD). Copy `megacache.hpp` into your project.

```bash
c++ -std=c++17 app.cpp -pthread -o app
```

```cpp
#include "megacache.hpp"

megacache::Client cache;                 // 127.0.0.1:6380
megacache::Policy policy;
policy.ttl = std::chrono::seconds(60);
policy.stale = std::chrono::seconds(300);
policy.tags = {"users"};

megacache::Loaded user = cache.get_or_load(
    "user:42", [] { return database_load_user(42); }, policy);
```

`Client` provides the Redis-style operations (`ping`, `get`, `set`, `mget`,
`mset`, `del`, `exists`, `expire`, `ttl`), the MegaCache operations (`put`,
`lease`, `invalidate`, `fetch`, `status`), `get_or_load`, and `command` for
any other command. Values are `std::string` and binary safe; a missing key is
an empty `std::optional`.

Failures throw a subclass of `megacache::Error`: `ConnectionError`,
`ProtocolError`, `TimeoutError`, or `CommandError`, whose `code()` is the
server's error code (`ERR`, `NOAUTH`, `WRONGPASS`, `BUSY`, ...).

See [`examples/get_or_load.cpp`](examples/get_or_load.cpp) and the
[language guide](../../docs/sdk-guide.md#c-1).

## Differences from the other SDKs

- **No TLS.** Run it inside a trusted network or behind a TLS-terminating
  proxy such as stunnel.
- **No local (L1) cache.** Every read goes to the server.
- `fetch` and `status` return the server's JSON text; the SDK does not bundle
  a JSON parser.

## Threads

A `Client` may be shared between threads; commands are serialized on its one
connection. `get_or_load` runs one loader per key for all threads sharing the
client, and the server's refresh lease extends that to other clients and
processes. For parallel throughput, give each thread its own `Client`.

## Tests

```bash
python3 conformance/run.py --sdk cpp   # shared SDK conformance suite
apps/feature-check/run.sh cpp          # 46 end-to-end feature checks
```
