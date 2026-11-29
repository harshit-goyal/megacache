# MegaCache SDKs

Version 1.0.0 SDK source, package metadata, examples, and conformance tests:

- [`python`](python/README.md) — install the repository root package
- [`node`](node/README.md) — package `@megacache/client`
- [`go`](go/README.md) — module `github.com/harshit-goyal/megacache/sdk/go`
- [`java`](java/README.md) — coordinate `io.megacache:megacache-client`
- [`csharp`](csharp/README.md) — project `MegaCache.Client`, .NET 8+
- [`c`](c/README.md) — `megacache.h` and `megacache.c`, C99 and POSIX sockets
- [`cpp`](cpp/README.md) — header-only `megacache.hpp`, C++17 and POSIX sockets

[Using MegaCache from your language](../docs/sdk-guide.md) shows the same
tasks in all seven.

Run `make conformance`; unavailable toolchains are reported as skipped rather
than claimed as validated.
