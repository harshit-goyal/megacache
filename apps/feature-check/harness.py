#!/usr/bin/env python3
"""Start real MegaCache servers and a fake origin, then run one check program.

    harness.py -- <command> [arguments...]

The check program is written in any language. It finds the servers through
environment variables and needs nothing but its MegaCache SDK:

    MEGACACHE_CHECK_HOST          always 127.0.0.1
    MEGACACHE_CHECK_PORT          RESP port of the open server
    MEGACACHE_CHECK_MANAGED_PORT  RESP port of the managed (multi-tenant) server

The harness exits with the check program's exit code.

Open server: three logical nodes, 200 entries, 8192-byte entries, 2-second
leases, intelligence enabled, events enabled, and these origins:

    catalog   /v1/     TTL 300 s, 404 cached negatively, tag origin:catalog
    swr       /swr/    TTL 1 s, stale-while-revalidate 20 s
    sie       /sie/    TTL 1 s, stale-if-error 30 s
    retrying  /retry/  two retries
    flaky     /flaky/  breaker opens after 3 failures for 1 s

The fake origin is deterministic, so a check can prove how often it was
contacted from the "version" (request count for that path) in each body:

    /v1/missing/...  always 404
    /v1/slow/...     200 after 300 ms
    /retry/...       500 for the first two requests to a path, then 200
    /flaky/...       500 for the first three requests to a path, then 200
    /sie/...         500 for the second request to a path only
    anything else    200

Managed server: users are named <tenant>-<role> with password pw-<username>.

    acme-admin, globex-admin, throttled-admin   tenant administrators
    acme-reader                                 read permission only
    acme-scoped                                 read/write, key prefix "public:"

The throttled tenant allows 1 operation per second with a burst of 5.
"""

import base64
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from megacache.auth import hash_password  # noqa: E402


class FakeOrigin(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128

    def __init__(self):
        super().__init__(("127.0.0.1", 0), _OriginHandler)
        self.hits = {}
        self.lock = threading.Lock()


class _OriginHandler(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802 - name required by BaseHTTPRequestHandler
        path = self.path.split("?", 1)[0]
        with self.server.lock:
            hit = self.server.hits.get(path, 0) + 1
            self.server.hits[path] = hit
        status = 200
        if path.startswith("/v1/missing/"):
            status = 404
        elif path.startswith("/retry/") and hit <= 2:
            status = 500
        elif path.startswith("/flaky/") and hit <= 3:
            status = 500
        elif path.startswith("/sie/") and hit == 2:
            status = 500
        if path.startswith("/v1/slow/"):
            time.sleep(0.3)
        body = json.dumps(
            {
                "path": path,
                "version": hit,
                "traceparent": self.headers.get("traceparent"),
            },
            separators=(",", ":"),
        ).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *arguments):
        pass


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def origins_document(port):
    common = {
        "base_url": "http://127.0.0.1:{}".format(port),
        "allowed_hosts": ["127.0.0.1"],
        "allowed_ports": [port],
        "allowed_ip_networks": ["127.0.0.1/32"],
        "timeout_seconds": 3,
    }

    def origin(name, prefix, **policy):
        return dict(common, name=name, allowed_path_prefixes=[prefix], **policy)

    return {
        "origins": [
            origin(
                "catalog", "/v1/", ttl_seconds=300, retry_attempts=0,
                negative_statuses=[404], negative_ttl_seconds=30,
                queue_timeout_seconds=3, breaker_failure_threshold=50,
                tags=["origin:catalog"],
            ),
            origin(
                "swr", "/swr/", ttl_seconds=1,
                stale_while_revalidate_seconds=20, retry_attempts=0,
            ),
            origin(
                "sie", "/sie/", ttl_seconds=1, stale_if_error_seconds=30,
                retry_attempts=0,
            ),
            origin(
                "retrying", "/retry/", retry_attempts=2,
                retry_backoff_seconds=0.01, retry_max_backoff_seconds=0.05,
            ),
            origin(
                "flaky", "/flaky/", retry_attempts=0,
                breaker_failure_threshold=3, breaker_open_seconds=1,
                breaker_half_open_requests=1,
            ),
        ]
    }


EVENTS_DOCUMENT = {
    "rules": [
        {
            "name": "product-change",
            "sources": ["postgres"],
            "operations": ["insert", "update", "delete"],
            "keys": ["product:{payload.id}"],
            "tags": ["category:{payload.category}"],
        }
    ],
    "dependencies": [{"dependency": "product:42", "dependent": "page:42"}],
}


def tenant(tenant_id, max_entries, ops_per_second, burst_ops):
    return {
        "id": tenant_id,
        "display_name": tenant_id,
        "quotas": {
            "max_entries": max_entries,
            "max_bytes": 4194304,
            "max_entry_bytes": 65536,
            "ops_per_second": ops_per_second,
            "burst_ops": burst_ops,
            "max_connections": 50,
            "origin_concurrency": 4,
        },
        "origins": [],
        "webhooks": [],
        "regions": ["local-primary"],
        "primary_region": "local-primary",
    }


def user(name, tenant_id, permissions, prefixes=(), roles=()):
    return {
        "username": name,
        "password_hash": hash_password("pw-" + name, 100_000),
        "permissions": list(permissions),
        "key_prefixes": list(prefixes),
        "tenant_id": tenant_id,
        "roles": list(roles),
    }


def write_json(path, document, private=False):
    descriptor = os.open(
        str(path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600 if private else 0o644
    )
    with os.fdopen(descriptor, "w", encoding="utf-8") as destination:
        json.dump(document, destination)


class Server:
    """One MegaCache server child process on free local ports."""

    def __init__(self, directory, name, settings):
        self.resp_port = free_port()
        self.http_port = free_port()
        self.log_path = directory / (name + "-server.log")
        environment = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("MEGACACHE_")
        }
        environment.update(
            {
                "PYTHONPATH": str(ROOT / "src"),
                "PYTHONUNBUFFERED": "1",
                "MEGACACHE_HOST": "127.0.0.1",
                "MEGACACHE_PORT": str(self.http_port),
                "MEGACACHE_RESP_HOST": "127.0.0.1",
                "MEGACACHE_RESP_PORT": str(self.resp_port),
                "MEGACACHE_LOG_FORMAT": "text",
                "MEGACACHE_SHUTDOWN_GRACE_SECONDS": "1",
            }
        )
        environment.update({key: str(value) for key, value in settings.items()})
        self.log = open(self.log_path, "wb")
        self.process = subprocess.Popen(
            [sys.executable, "-m", "megacache", "serve"],
            cwd=str(directory),
            env=environment,
            stdout=self.log,
            stderr=subprocess.STDOUT,
        )
        self._await_ready()

    def _await_ready(self):
        deadline = time.monotonic() + 20
        url = "http://127.0.0.1:{}/healthz".format(self.http_port)
        while time.monotonic() < deadline and self.process.poll() is None:
            try:
                with urllib.request.urlopen(url, timeout=1) as response:
                    if response.status == 200:
                        return
            except OSError:
                time.sleep(0.1)
        self.stop()
        raise RuntimeError(
            "MegaCache server did not start. Log:\n"
            + self.log_path.read_text(encoding="utf-8", errors="replace")[-3000:]
        )

    def stop(self):
        self.process.terminate()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
        self.log.close()


def start_open_server(directory, origin_port):
    directory.mkdir()
    write_json(directory / "origins.json", origins_document(origin_port))
    write_json(directory / "events.json", EVENTS_DOCUMENT)
    return Server(
        directory,
        "open",
        {
            "MEGACACHE_MAX_ENTRIES": 200,
            "MEGACACHE_MAX_ENTRY_BYTES": 8192,
            "MEGACACHE_LEASE_SECONDS": 2,
            "MEGACACHE_CLUSTER_NODES": "node-a,node-b,node-c",
            "MEGACACHE_NODE_ID": "node-a",
            "MEGACACHE_REPLICA_COUNT": 3,
            "MEGACACHE_ORIGINS_FILE": directory / "origins.json",
            "MEGACACHE_EVENTS_FILE": directory / "events.json",
            "MEGACACHE_EVENT_STATE_FILE": directory / "events-state.json",
            "MEGACACHE_INTELLIGENCE_ENABLED": "true",
            "MEGACACHE_INTELLIGENCE_STATE_FILE": directory / "intelligence-state.json",
        },
    )


def start_managed_server(directory):
    directory.mkdir()
    admin = dict(permissions=["admin"], roles=["tenant_admin"])
    write_json(
        directory / "users.json",
        {
            "version": 2,
            "users": [
                user("acme-admin", "acme", **admin),
                user("acme-reader", "acme", ["read"]),
                user("acme-scoped", "acme", ["read", "write"], prefixes=["public:"]),
                user("globex-admin", "globex", **admin),
                user("throttled-admin", "throttled", **admin),
            ],
        },
        private=True,
    )
    write_json(
        directory / "control-plane.json",
        {
            "version": 1,
            "default_tenant": "acme",
            "tenants": [
                tenant("acme", 1000, 1000, 2000),
                tenant("globex", 1000, 1000, 2000),
                tenant("throttled", 100, 1, 5),
            ],
        },
    )
    master_key = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii")
    return Server(
        directory,
        "managed",
        {
            "MEGACACHE_USERS_FILE": directory / "users.json",
            "MEGACACHE_CONTROL_PLANE_FILE": directory / "control-plane.json",
            "MEGACACHE_CONTROL_STATE_DIRECTORY": directory / "control-state",
            "MEGACACHE_CONTROL_MASTER_KEY": master_key,
            "MEGACACHE_EVENT_STATE_FILE": directory / "events-state.json",
            "MEGACACHE_INTELLIGENCE_STATE_FILE": directory / "intelligence-state.json",
        },
    )


def main(arguments):
    if len(arguments) < 2 or arguments[0] != "--":
        print(__doc__.strip().split("\n\n")[0], file=sys.stderr)
        print("\nusage: harness.py -- <command> [arguments...]", file=sys.stderr)
        return 2
    command = arguments[1:]
    directory = Path(tempfile.mkdtemp(prefix="megacache-feature-check-")).resolve()
    origin = FakeOrigin()
    threading.Thread(target=origin.serve_forever, daemon=True).start()
    servers = []
    try:
        servers.append(start_open_server(directory / "open", origin.server_address[1]))
        servers.append(start_managed_server(directory / "managed"))
        environment = dict(os.environ)
        environment.update(
            {
                "MEGACACHE_CHECK_HOST": "127.0.0.1",
                "MEGACACHE_CHECK_PORT": str(servers[0].resp_port),
                "MEGACACHE_CHECK_MANAGED_PORT": str(servers[1].resp_port),
            }
        )
        code = subprocess.run(command, env=environment, check=False).returncode
    except RuntimeError as error:
        print("ABORTED: {}".format(error), file=sys.stderr)
        code = 2
    finally:
        for server in servers:
            server.stop()
        origin.shutdown()
        origin.server_close()
    if code == 0:
        shutil.rmtree(directory, ignore_errors=True)
    else:
        print("server logs are kept in {}".format(directory), file=sys.stderr)
    return code


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
