# Using MegaCache from your language

MegaCache has SDKs for Python, Node.js, Go, Java, C#, C, and C++. This guide
shows the same five tasks in each one:

1. connect;
2. store and read a plain value;
3. store a value with fresh and stale windows and a tag;
4. load a value on a miss so that concurrent callers share one load;
5. invalidate by tag and handle a server error.

Every example assumes a server on `127.0.0.1:6380`:

```bash
python3 -m pip install .
mc serve
```

Any Redis client also works for the plain commands, because MegaCache speaks
RESP2. The SDKs add the MegaCache operations and typed errors. See the
[SDK reference](sdks.md) for the behavior they share and the
[RESP command reference](resp.md) for every command.

## What each SDK supports

| | Python | Node.js | Go | Java | C# | C | C++ |
|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| Minimum version | 3.9 | 18 | 1.20 | 11 | .NET 8 | C99, POSIX | C++17, POSIX |
| Redis-style commands | yes | yes | yes | yes | yes | yes | yes |
| `put`, `lease`, `invalidate`, `fetch`, `status` | yes | yes | yes | yes | yes | yes | yes |
| Load on a miss (`get_or_load`) | yes | yes | yes | yes | yes | yes | yes |
| Typed errors with the server's code | yes | yes | yes | yes | yes | yes | yes |
| Named users (`AUTH username password`) | yes | yes | yes | yes | yes | yes | yes |
| TLS | yes | yes | yes | yes | yes | no | no |
| Local (L1) cache in the client | yes | yes | yes | yes | no | no | no |
| One client shared between threads | yes | yes | yes | yes | yes | no | yes |
| Parsed `fetch` and `status` results | yes | yes | yes | JSON text | yes | JSON text | JSON text |

The C and C++ SDKs have no TLS: use them inside a trusted network or behind a
TLS-terminating proxy.

## Ideas shared by every SDK

**Fresh and stale windows.** `put` stores a value that is *fresh* for its TTL
and then *stale* for a further window. A stale value is still returned, which
lets you serve it while someone refreshes it. Plain `set` stores a value with
an optional expiry and no stale window.

**Loading on a miss.** `get_or_load` asks MegaCache for a refresh lease. One
caller receives it, runs your loader, and stores the result; everyone else
waits for that result or is served the stale value. This is what prevents a
stampede on your database when a popular key expires. A loader that fails
stores nothing.

**Tags.** A value can carry tags. `invalidate("catalog")` removes every value
tagged `catalog` in one call, with no key scan.

**Errors.** A command the server rejects raises a command error whose *code*
is the first word of the server's message: `ERR`, `NOAUTH` (credentials
required), `WRONGPASS`, `BUSY` (a tenant quota is exhausted), or
`TENANTUNAVAILABLE`. Network failures and malformed replies are separate
error types.

## Python

The SDK is part of the `megacache` package:

```bash
python3 -m pip install .
```

```python
from megacache.client import CachePolicy, MegaCacheClient, MegaCacheCommandError

with MegaCacheClient("127.0.0.1", 6380) as cache:
    # Plain key/value, with an optional expiry in seconds.
    cache.set("greeting", "hello", 300)
    print(cache.get("greeting"))                      # b'hello'

    # Fresh for 60 s, stale for 300 s more, removable by tag.
    cache.put("product:1", '{"id":1}', ttl_seconds=60, stale_seconds=300, tags=("catalog",))

    # Load once on a miss; concurrent callers share the load.
    user = cache.get_or_load(
        "user:42",
        lambda: b'{"id":42}',                         # your database query
        CachePolicy(ttl_seconds=60, stale_seconds=300, tags=("users",)),
    )
    print(user.value, user.state)

    print(cache.invalidate("catalog"))                # 1

    try:
        cache.command("LPUSH", "list", "x")
    except MegaCacheCommandError as error:
        print(error.code)                             # ERR
```

- Values come back as `bytes`; a missing key is `None`.
- Authenticate with `MegaCacheClient(host, port, "password", username="alice")`
  and enable TLS with `tls=True`.
- Other errors are `MegaCacheConnectionError` and `MegaCacheProtocolError`;
  all derive from `MegaCacheClientError`.
- `cache.fetch(key, origin, path)` returns a `FetchResult` with `state`,
  `value`, `status_code`, and `attempts`.

## Node.js

```bash
npm install ./sdk/node
```

```js
const { MegaCacheClient, CommandError } = require("@megacache/client");

async function main() {
  const cache = new MegaCacheClient({ host: "127.0.0.1", port: 6380 });
  try {
    // Plain key/value, with an optional expiry in seconds.
    await cache.set("greeting", "hello", 300);
    console.log((await cache.get("greeting")).toString());   // hello

    // Fresh for 60 s, stale for 300 s more, removable by tag.
    await cache.put("product:1", '{"id":1}', { ttlSeconds: 60, staleSeconds: 300, tags: ["catalog"] });

    // Load once on a miss; concurrent callers share the load.
    const user = await cache.getOrLoad(
      "user:42",
      async () => '{"id":42}',                                // your database query
      { ttlSeconds: 60, staleSeconds: 300, tags: ["users"] }
    );
    console.log(user.value.toString(), user.state);

    console.log(await cache.invalidate("catalog"));           // 1

    try {
      await cache.command("LPUSH", "list", "x");
    } catch (error) {
      if (error instanceof CommandError) console.log(error.code);   // ERR
      else throw error;
    }
  } finally {
    cache.close();
  }
}

main();
```

- Values come back as `Buffer`; a missing key is `null`.
- Authenticate with `{ username, password }` and enable TLS with `{ tls: true }`
  in the constructor options.
- Other errors are `ConnectionError` and `ProtocolError`; all derive from
  `MegaCacheError`.
- Call `cache.close()` when finished, or the open socket keeps the process
  alive.

## Go

```bash
go get github.com/harshit-goyal/megacache/sdk/go
```

```go
package main

import (
	"errors"
	"fmt"
	"time"

	megacache "github.com/harshit-goyal/megacache/sdk/go"
)

func main() {
	cache, err := megacache.New(megacache.Options{Address: "127.0.0.1:6380"})
	if err != nil {
		panic(err)
	}
	defer cache.Close()

	// Plain key/value; a zero expiry stores the value without a deadline.
	if err := cache.Set("greeting", []byte("hello"), 300*time.Second); err != nil {
		panic(err)
	}
	value, _ := cache.Get("greeting")
	fmt.Println(string(value)) // hello

	// Fresh for 60 s, stale for 300 s more, removable by tag.
	policy := megacache.CachePolicy{TTL: time.Minute, Stale: 5 * time.Minute, Tags: []string{"catalog"}}
	if err := cache.Put("product:1", []byte(`{"id":1}`), policy, ""); err != nil {
		panic(err)
	}

	// Load once on a miss; concurrent callers share the load.
	user, err := cache.GetOrLoad("user:42", func() ([]byte, error) {
		return []byte(`{"id":42}`), nil // your database query
	}, megacache.CachePolicy{TTL: time.Minute, Stale: 5 * time.Minute, Tags: []string{"users"}})
	if err != nil {
		panic(err)
	}
	fmt.Println(string(user.Value), user.State)

	removed, _ := cache.Invalidate("catalog")
	fmt.Println(removed) // 1

	_, err = cache.Command("LPUSH", "list", "x")
	var commandError *megacache.CommandError
	if errors.As(err, &commandError) {
		fmt.Println(commandError.Code) // ERR
	}
}
```

- Values are `[]byte`; a missing key is `nil`.
- Authenticate with `Options{Username: ..., Password: ...}` and enable TLS
  with `TLS: true`.
- Other errors are `*ConnectionError` and `*ProtocolError`; match them with
  `errors.As`.
- A zero `CachePolicy.Stale` means "use the five-minute default". For no stale
  window at all, write `megacache.CachePolicy{TTL: time.Minute}.WithStale(0)`.

## Java

Build the SDK from `sdk/java` (`mvn install`) and depend on
`io.megacache:megacache-client:1.0.0`, or compile its two source files with
your project.

```java
import io.megacache.MegaCacheClient;
import io.megacache.MegaCacheClient.CachePolicy;
import io.megacache.MegaCacheClient.CachedValue;
import io.megacache.MegaCacheClient.CommandException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

public class Guide {
    public static void main(String[] args) throws Exception {
        MegaCacheClient.Options options = new MegaCacheClient.Options();
        options.host = "127.0.0.1";
        options.port = 6380;
        try (MegaCacheClient cache = new MegaCacheClient(options)) {
            // Plain key/value, with an optional expiry (null for none).
            cache.set("greeting", "hello".getBytes(StandardCharsets.UTF_8), Duration.ofSeconds(300));
            System.out.println(new String(cache.get("greeting"), StandardCharsets.UTF_8));   // hello

            // Fresh for 60 s, stale for 300 s more, removable by tag.
            CachePolicy policy = new CachePolicy();
            policy.ttl = Duration.ofSeconds(60);
            policy.stale = Duration.ofSeconds(300);
            policy.tags = List.of("catalog");
            cache.put("product:1", "{\"id\":1}".getBytes(StandardCharsets.UTF_8), policy, null);

            // Load once on a miss; concurrent callers share the load.
            CachedValue user = cache.getOrLoad(
                "user:42",
                () -> "{\"id\":42}".getBytes(StandardCharsets.UTF_8),   // your database query
                new CachePolicy());
            System.out.println(new String(user.value, StandardCharsets.UTF_8) + " " + user.state);

            System.out.println(cache.invalidate("catalog"));   // 1

            try {
                cache.command("LPUSH", "list", "x");
            } catch (CommandException error) {
                System.out.println(error.code);                // ERR
            }
        }
    }
}
```

- Values are `byte[]`; a missing key is `null`.
- Authenticate by setting `options.username` and `options.password`, and
  enable TLS with `options.tls = true`.
- Other errors are `ConnectionException` and `ProtocolException`; all extend
  `MegaCacheException`, which is an `IOException`.
- A default `CachePolicy` is fresh for 60 seconds and stale for 300 more.
- `fetch` and `status` return the server's JSON as a `String`.

## C#

Reference the SDK project (.NET 8 or newer), or copy its one source file,
`sdk/csharp/MegaCache.Client/MegaCacheClient.cs`, into your project:

```bash
dotnet add reference sdk/csharp/MegaCache.Client/MegaCache.Client.csproj
```

```csharp
using System.Text;
using MegaCache;

using var cache = new MegaCacheClient("127.0.0.1", 6380);

// Plain key/value, with an optional expiry.
cache.Set("greeting", "hello", TimeSpan.FromSeconds(300));
Console.WriteLine(cache.GetString("greeting"));                     // hello

// Fresh for 60 s, stale for 300 s more, removable by tag.
var policy = new CachePolicy
{
    Ttl = TimeSpan.FromSeconds(60),
    Stale = TimeSpan.FromSeconds(300),
    Tags = new[] { "catalog" },
};
cache.Put("product:1", "{\"id\":1}", policy);

// Load once on a miss; concurrent callers share the load.
CachedValue user = cache.GetOrLoad(
    "user:42",
    () => Encoding.UTF8.GetBytes("{\"id\":42}"),                    // your database query
    new CachePolicy { Tags = new[] { "users" } });
Console.WriteLine($"{user.Text} {user.State}");

Console.WriteLine(cache.Invalidate("catalog"));                     // 1

try
{
    cache.Command("LPUSH", "list", "x");
}
catch (CommandException error)
{
    Console.WriteLine(error.Code);                                  // ERR
}
```

- Values are `byte[]`; a missing key is `null`. `GetString` and
  `CachedValue.Text` decode UTF-8 for you.
- Authenticate and enable TLS through `MegaCacheOptions`:
  `new MegaCacheClient(new MegaCacheOptions { Username = ..., Password = ..., Tls = true })`.
  Set `TlsCaFile` to trust a private certificate authority.
- Other errors are `ConnectionException` and `ProtocolException`; all derive
  from `MegaCacheException`.
- A default `CachePolicy` is fresh for 60 seconds and stale for 300 more.
- Every method blocks; there is no async API and no local (L1) cache.
- `Fetch` returns a `FetchResult`; `Status` returns a `JsonElement`.

## C

Add `sdk/c/megacache.h` and `sdk/c/megacache.c` to your build:

```bash
cc -std=c99 -Isdk/c app.c sdk/c/megacache.c -o app
```

```c
#include "megacache.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Your database query. Return 0 and a malloc'd buffer; the SDK frees it. */
static int load_user(void *context, char **data, size_t *length) {
    const char *row = "{\"id\":42}";
    (void)context;
    *length = strlen(row);
    *data = malloc(*length);
    if (*data == NULL) return 1;
    memcpy(*data, row, *length);
    return 0;
}

int main(void) {
    mc_options options = {0};
    const char *tags[] = {"catalog"};
    mc_policy policy = MC_POLICY_DEFAULT;
    mc_value value;
    mc_reply *reply;
    long long removed;
    mc_client *cache;

    options.host = "127.0.0.1";
    options.port = 6380;
    cache = mc_client_new(&options);

    /* Plain key/value; the last argument is an expiry in seconds (0 = none). */
    if (mc_set(cache, "greeting", "hello", 5, 300) != MC_OK) {
        fprintf(stderr, "%s\n", mc_error_message(cache));
        return 1;
    }
    mc_get(cache, "greeting", &value);
    if (value.found) printf("%s\n", value.data);              /* hello */
    mc_value_free(&value);

    /* Fresh for 60 s, stale for 300 s more, removable by tag. */
    policy.ttl_seconds = 60;
    policy.stale_seconds = 300;
    policy.tags = tags;
    policy.tag_count = 1;
    mc_put(cache, "product:1", "{\"id\":1}", 8, &policy, NULL);

    /* Load once on a miss; other clients wait for this load. */
    policy.tags = NULL;
    policy.tag_count = 0;
    if (mc_get_or_load(cache, "user:42", load_user, NULL, &policy, &value, NULL) == MC_OK) {
        printf("%s\n", value.data);
        mc_value_free(&value);
    }

    mc_invalidate(cache, tags, 1, &removed);
    printf("%lld\n", removed);                                /* 1 */

    if (mc_call(cache, &reply, "LPUSH", "list", "x", NULL) == MC_ERR_COMMAND) {
        printf("%s\n", mc_error_code(cache));                 /* ERR */
    }
    mc_client_free(cache);
    return 0;
}
```

- Every function returns an `mc_status`. `MC_OK` is success;
  `mc_error_message(cache)` describes the last failure and, after
  `MC_ERR_COMMAND`, `mc_error_code(cache)` is the server's code.
- Values are binary safe: use `value.length`. They are also NUL-terminated so
  text can be printed directly. A missing key has `value.found == 0`.
- You own what the SDK hands back. Free it with `mc_value_free`,
  `mc_lease_free`, `mc_string_free`, or `mc_reply_free`.
- Authenticate by setting `options.username` and `options.password`.
- A client is not thread safe; create one per thread.
- `mc_fetch` and `mc_status_json` give you the server's JSON text.

## C++

Copy `sdk/cpp/megacache.hpp` into your project; it is header-only:

```bash
c++ -std=c++17 -Isdk/cpp app.cpp -pthread -o app
```

```cpp
#include "megacache.hpp"

#include <iostream>

int main() {
    megacache::Options options;
    options.host = "127.0.0.1";
    options.port = 6380;
    megacache::Client cache(options);

    // Plain key/value, with an optional expiry.
    cache.set("greeting", "hello", std::chrono::seconds(300));
    std::cout << cache.get("greeting").value_or("(missing)") << "\n";   // hello

    // Fresh for 60 s, stale for 300 s more, removable by tag.
    megacache::Policy policy;
    policy.ttl = std::chrono::seconds(60);
    policy.stale = std::chrono::seconds(300);
    policy.tags = {"catalog"};
    cache.put("product:1", R"({"id":1})", policy);

    // Load once on a miss; concurrent callers share the load.
    megacache::Loaded user = cache.get_or_load(
        "user:42", [] { return std::string(R"({"id":42})"); });         // your database query
    std::cout << user.value << "\n";

    std::cout << cache.invalidate({"catalog"}) << "\n";                 // 1

    try {
        cache.command({"LPUSH", "list", "x"});
    } catch (const megacache::CommandError& error) {
        std::cout << error.code() << "\n";                              // ERR
    }
}
```

- Values are binary-safe `std::string`; a missing key is an empty
  `std::optional`.
- Authenticate by setting `options.username` and `options.password`.
- Other errors are `ConnectionError`, `ProtocolError`, and `TimeoutError`; all
  derive from `megacache::Error`.
- A default `Policy` is fresh for 60 seconds and stale for 300 more.
- `del` and `exists` take a list: `cache.del({"a", "b"})`.
- `fetch` and `status` return the server's JSON text.

## Doing the refresh yourself

`get_or_load` covers most uses. When you need control over the refresh, use
the lease directly. The states are the same in every SDK:

| State | You hold | What to do |
|---|---|---|
| `fresh` | the value | Use it. |
| `stale` | the stale value | Use it; another client is refreshing. |
| `stale_lease` | the stale value and a token | Use it, load a new value, and `put` it with the token. |
| `lease` | a token | Load the value and `put` it with the token. |
| `loading` | a retry interval | Wait that long and ask again. |

```python
lease = cache.lease("report:daily")
if lease.state in ("lease", "stale_lease"):
    fresh = build_report()                      # only one client gets here
    cache.put("report:daily", fresh, ttl_seconds=300, lease_token=lease.lease_token)
```

A token works for one write and expires after the server's lease duration
(`MEGACACHE_LEASE_SECONDS`, 30 seconds by default). A write with an expired or
wrong token is rejected with a command error.

## Reading through an origin

When the server has [HTTP origins](origins.md) configured, it can fetch the
value itself. You name the origin and a path; you never pass a URL.

| SDK | Call |
|---|---|
| Python | `cache.fetch("product:1", "catalog", "/v1/products/1")` |
| Node.js | `await cache.fetch("product:1", "catalog", "/v1/products/1")` |
| Go | `cache.Fetch("product:1", "catalog", "/v1/products/1", false, "")` |
| Java | `cache.fetch("product:1", "catalog", "/v1/products/1", false, null)` |
| C# | `cache.Fetch("product:1", "catalog", "/v1/products/1")` |
| C | `mc_fetch(cache, "product:1", "catalog", "/v1/products/1", 0, NULL, &json)` |
| C++ | `cache.fetch("product:1", "catalog", "/v1/products/1")` |

The result's `state` is `refreshed` (the origin was contacted), `fresh`,
`stale`, `stale_if_error`, or `negative` (a cached 404). An origin failure
with nothing usable in the cache is a command error.

## Testing an SDK

Two suites run every SDK against a real server:

```bash
python3 conformance/run.py --sdk all     # protocol conformance, all seven SDKs
apps/feature-check/run.sh all            # end-to-end feature checks
```

The feature checks cover Java, Python, Go, C#, C, and C++; see
[`apps/feature-check`](../apps/feature-check/README.md). Toolchains that are
not installed are reported as skipped.
