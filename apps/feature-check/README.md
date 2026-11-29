# MegaCache feature check

End-to-end tests that use MegaCache the way an application would: through an
SDK, against real server processes. Each language has its own check program,
and every program prints one `PASS`/`FAIL` line per behavior.

```bash
apps/feature-check/run.sh            # every language with an installed toolchain
apps/feature-check/run.sh cpp        # one of: java, python, go, csharp, c, cpp
```

All runs need `python3` for the servers (set `MEGACACHE_PYTHON` to use another
interpreter). Each language also needs its toolchain: a JDK 11+ for Java,
Go 1.20+ for Go, the .NET SDK 8+ for C#, a C99 compiler for C, a C++17
compiler for C++. A language takes 15 to 25 seconds. The exit code is `0` when every check passes. Server logs are kept in
a printed temporary directory whenever something fails.

| Language | SDK under test | Checks |
|---|---|---:|
| Java | `sdk/java` | 83 |
| Python | `megacache.client` | 44 |
| Go | `sdk/go` | 44 |
| C# | `sdk/csharp` | 45 |
| C | `sdk/c` | 42 |
| C++ | `sdk/cpp` | 46 |

## What is covered

Every language checks these areas through its SDK:

| Area | Behaviors |
|---|---|
| Core commands | `PING`, `SET`/`GET`, binary values, `DEL`, `EXISTS`, `MSET`/`MGET`, `TTL`, `EXPIRE`, expiry, typed errors |
| Bounded memory | per-entry byte limit, LRU eviction order |
| Fresh and stale windows | fresh → stale → miss, stale reads with a refresh lease |
| Refresh leases | single owner, wrong and reused tokens, lease expiry |
| Tag invalidation | single tag, several tags |
| Load on a miss | one loader run for concurrent callers, cross-client invalidation, loader failure |
| Read-through origins | caching, `REFRESH`, negative caching, stale-while-revalidate, stale-if-error, trace propagation |
| Origin protection | retries, circuit breaker open and recovery, request policy |
| Freshness events | rule invalidation, duplicates, dependencies |
| Cluster and intelligence | status, explain without value leakage |
| Authentication and tenants | credentials, read-only users, key prefixes, tenant isolation, quota errors |

The Java program covers more, because it also drives the HTTP API and the
control plane: HTTP cache routes and RESP/HTTP interoperability, signed
webhooks, dead letters, connection bursts, pipelining, backup and restore,
audit, and usage metering.

Not covered anywhere: TLS, the Kafka and database adapter classes (embedded
Python APIs), deployment and billing metadata, tenant deletion, and anything
that needs more than one server process.

## How it works

`harness.py` starts two real MegaCache servers and a fake origin, exports
their ports, and runs one check program:

```bash
python3 apps/feature-check/harness.py -- ./my-check-program
```

| Variable | Meaning |
|---|---|
| `MEGACACHE_CHECK_HOST` | Always `127.0.0.1` |
| `MEGACACHE_CHECK_PORT` | RESP port of the open server (origins, events, three logical nodes) |
| `MEGACACHE_CHECK_MANAGED_PORT` | RESP port of the managed server (named users, three tenants) |

The fake origin is deterministic. Every response body carries a `version`
that counts requests to that path, so a check can prove how often MegaCache
contacted the origin using nothing but its SDK. Some paths fail on fixed
requests, which makes retries, stale-if-error, and the circuit breaker
testable without a control channel. The docstring in `harness.py` lists the
server settings, origin paths, and user accounts.

The Java program predates the harness and starts its own servers.

## Adding a language

1. Write a program that reads the three variables above and exercises the SDK.
   `python/feature_check.py` is the shortest one to copy from.
2. Print results in the same `PASS`/`FAIL` format and exit non-zero on failure.
3. Add a `run_<language>` function and the language name to `run.sh`.
4. Add the language to the `feature-check` matrix in `.github/workflows/ci.yml`.

## Layout

| Path | Purpose |
|---|---|
| `run.sh` | Builds and runs one language or all of them |
| `harness.py` | Servers and fake origin for every program except Java |
| `python/feature_check.py` | Python SDK checks |
| `go/main.go` | Go SDK checks |
| `csharp/Program.cs` | C# SDK checks |
| `c/feature_check.c` | C SDK checks |
| `cpp/feature_check.cpp` | C++ SDK checks |
| `java/src/` | Java SDK, HTTP API, and control-plane checks |
