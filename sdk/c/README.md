# MegaCache C SDK 1.0

A dependency-free RESP2 client in C99 for POSIX systems (Linux, macOS, BSD).
It is two files: add `megacache.h` and `megacache.c` to your build.

```bash
cc -std=c99 app.c megacache.c -o app
```

```c
#include "megacache.h"

mc_client *cache = mc_client_new(NULL);          /* 127.0.0.1:6380 */
mc_policy policy = MC_POLICY_DEFAULT;
mc_value user;
policy.ttl_seconds = 60;
policy.stale_seconds = 300;

if (mc_get_or_load(cache, "user:42", load_user, NULL, &policy, &user, NULL) == MC_OK) {
    printf("%.*s\n", (int)user.length, user.data);
    mc_value_free(&user);
} else {
    fprintf(stderr, "%s\n", mc_error_message(cache));
}
mc_client_free(cache);
```

It provides the Redis-style operations (`mc_ping`, `mc_get`, `mc_set`,
`mc_mget`, `mc_mset`, `mc_del`, `mc_exists`, `mc_expire`, `mc_ttl`), the
MegaCache operations (`mc_put`, `mc_lease_acquire`, `mc_invalidate`,
`mc_fetch`, `mc_status_json`), lease-coordinated `mc_get_or_load`, and
`mc_command`/`mc_call` for any other command. Every function returns an
`mc_status`; after `MC_ERR_COMMAND`, `mc_error_code` gives the server's error
code (`ERR`, `NOAUTH`, `WRONGPASS`, `BUSY`, ...).

See [`examples/get_or_load.c`](examples/get_or_load.c) and the
[language guide](../../docs/sdk-guide.md#c).

## Differences from the other SDKs

- **No TLS.** Run it inside a trusted network or behind a TLS-terminating
  proxy such as stunnel.
- **No local (L1) cache.** Every read goes to the server.
- **One client per thread.** A client owns one connection and is not thread
  safe. `mc_get_or_load` still runs a loader once across threads and
  processes, because the server's refresh lease coordinates them.
- `mc_fetch` and `mc_status_json` return the server's JSON text; the SDK does
  not bundle a JSON parser.

## Memory

Values, leases, JSON strings, and replies returned through an out-parameter
belong to the caller. Release them with `mc_value_free`, `mc_lease_free`,
`mc_string_free`, and `mc_reply_free`. Values are binary safe and also
NUL-terminated for convenience.

## Tests

```bash
python3 conformance/run.py --sdk c     # shared SDK conformance suite
apps/feature-check/run.sh c            # 42 end-to-end feature checks
```
