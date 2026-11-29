# MegaCache feature check

A small Java application that tests MegaCache from the outside, the way a real
client would. It starts real MegaCache server processes, drives them through
the Java SDK and the HTTP API, and prints one `PASS`/`FAIL` line per behavior.

```bash
apps/feature-check/run.sh
```

Requires a JDK (11 or newer) and `python3` on `PATH`. Set `MEGACACHE_PYTHON`
to use another interpreter. A full run takes about 25 seconds. The exit code is
`0` when every check passes, `1` when a check fails, and `2` when a server
could not be started. Server logs are kept in the printed work directory
whenever something fails.

## What it covers

The run uses two servers.

**Open server** (three logical nodes, origins, events and intelligence enabled):

| Area | Checks |
|---|---|
| Core commands | `PING`, `SET`/`GET`, binary values, `DEL`, `EXISTS`, `MSET`/`MGET`, `TTL`, `EXPIRE`, expiry, `DBSIZE`, `FLUSHDB`, pipelining, error handling |
| Bounded memory | per-entry byte limit, LRU eviction order |
| Fresh and stale windows | fresh → stale → miss, stale reads with a refresh lease |
| Refresh leases | single owner, wrong and reused tokens, lease expiry, 40-caller stampede |
| Tag invalidation | single tag, several tags, replaced tags |
| Java SDK `getOrLoad` | coalesced loading, cross-client invalidation, loader failure |
| Read-through origins | caching, `REFRESH`, coalescing, negative caching, stale-while-revalidate, stale-if-error, trace propagation |
| Origin protection | retries, failure handling, circuit breaker open and recovery |
| Origin request policy | URLs, disallowed paths, dot segments, unknown origins |
| Freshness events | rule invalidation, duplicates, replays, dependencies, dead letters, HTTP ingestion, signed webhooks |
| HTTP API | cache CRUD, RESP/HTTP interoperability, leases, invalidation, fetch, bad requests |
| Cluster and operations | status, topology, invalidation cursor, health and metrics |
| Connection handling | a burst of simultaneous connections |
| Intelligence | explain, recommendations, experiments, policy simulation |

**Managed server** (named users and four tenants):

| Area | Checks |
|---|---|
| Authentication | missing, wrong and valid credentials on RESP and HTTP |
| Permissions | read-only users, key-prefix scoping, administrator-only commands |
| Tenant isolation | independent keys, tags and `FLUSHDB`; identity cannot be switched or spoofed |
| Quotas | entry quota, operation-rate quota, no cross-tenant throttling |
| Backup and audit | backup, validation, restore, forged tokens, audit contents, usage metering |

## Layout

| File | Purpose |
|---|---|
| `FeatureCheck.java` | Entry point |
| `StandaloneChecks.java` | Checks against the open server |
| `ManagedChecks.java` | Checks against the managed server |
| `ServerProcess.java` | Starts and stops a MegaCache server; HTTP helper |
| `FakeOrigin.java` | The backend API MegaCache reads through; counts requests |
| `Report.java` | Check runner and assertions |
| `Json.java` | Minimal JSON reader |

Not covered: TLS, the Kafka and database adapter classes (they are embedded
Python APIs), deployment and billing metadata, tenant deletion, and anything
that needs more than one server process.
