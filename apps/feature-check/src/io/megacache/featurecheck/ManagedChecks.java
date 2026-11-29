package io.megacache.featurecheck;

import static io.megacache.featurecheck.Report.eventually;
import static io.megacache.featurecheck.Report.expect;
import static io.megacache.featurecheck.Report.expectEquals;
import static io.megacache.featurecheck.StandaloneChecks.bytes;
import static io.megacache.featurecheck.StandaloneChecks.expectCommandError;
import static io.megacache.featurecheck.StandaloneChecks.policy;
import static io.megacache.featurecheck.StandaloneChecks.text;

import io.megacache.MegaCacheClient;
import io.megacache.MegaCacheClient.CommandException;
import io.megacache.featurecheck.ServerProcess.HttpResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;

/**
 * Checks against one server in managed mode: named users, permissions and
 * key prefixes, tenant isolation, quotas, backup/restore, and audit.
 */
final class ManagedChecks {
    private final Report report;
    private final ServerProcess server;

    private ManagedChecks(Report report, ServerProcess server) {
        this.report = report;
        this.server = server;
    }

    static void run(Report report, Path repoRoot, Path workDirectory) throws Exception {
        Path users = workDirectory.resolve("users.json");
        Path controlPlane = workDirectory.resolve("control-plane.json");
        Files.writeString(users, usersDocument());
        Files.setPosixFilePermissions(users, PosixFilePermissions.fromString("rw-------"));
        Files.writeString(controlPlane, controlPlaneDocument());
        byte[] masterKey = new byte[32];
        new SecureRandom().nextBytes(masterKey);

        Map<String, String> settings = new HashMap<>();
        settings.put("MEGACACHE_USERS_FILE", users.toString());
        settings.put("MEGACACHE_CONTROL_PLANE_FILE", controlPlane.toString());
        settings.put("MEGACACHE_CONTROL_STATE_DIRECTORY", workDirectory.resolve("control-state").toString());
        settings.put("MEGACACHE_CONTROL_MASTER_KEY", Base64.getUrlEncoder().encodeToString(masterKey));
        settings.put("MEGACACHE_EVENT_STATE_FILE", workDirectory.resolve("events-state.json").toString());
        settings.put("MEGACACHE_INTELLIGENCE_STATE_FILE", workDirectory.resolve("intelligence-state.json").toString());

        try (ServerProcess server = new ServerProcess(repoRoot, workDirectory, "managed", settings)) {
            ManagedChecks checks = new ManagedChecks(report, server);
            checks.authentication();
            checks.permissions();
            checks.tenantIsolation();
            checks.quotas();
            checks.backupAndRestore();
        }
    }

    private void authentication() {
        report.section("Authentication");
        report.check("commands without credentials are refused on RESP and HTTP", () -> {
            try (MegaCacheClient anonymous = server.client()) {
                expectCommandError(() -> anonymous.get("auth:key"));
                expectCommandError(() -> anonymous.set("auth:key", bytes("x"), null));
            }
            expectEquals(401, server.get("/v1/cache/auth%3Akey", null, null).status, "HTTP GET without credentials");
        });
        report.check("a wrong password is refused on RESP and HTTP", () -> {
            try (MegaCacheClient client = server.client("acme-admin", "not-the-password")) {
                expectCommandError(client::ping);
            }
            expectEquals(401, server.get("/v1/cache/auth%3Akey", "acme-admin", "not-the-password").status,
                "HTTP GET with a wrong password");
            expectEquals(401, server.get("/v1/cache/auth%3Akey", "no-such-user", "pw").status,
                "HTTP GET with an unknown user");
        });
        report.check("valid credentials work, and the health probe stays public", () -> {
            try (MegaCacheClient client = server.client("acme-admin", "pw-acme-admin")) {
                client.set("auth:key", bytes("ok"), null);
                expectEquals("ok", text(client.get("auth:key")), "authenticated round trip");
            }
            expectEquals(200, server.get("/v1/cache/auth%3Akey", "acme-admin", "pw-acme-admin").status,
                "HTTP GET with valid credentials");
            expectEquals(200, server.get("/healthz", null, null).status, "/healthz without credentials");
        });
    }

    private void permissions() {
        report.section("Permissions and key prefixes");
        report.check("a read-only user can read but not write, delete or invalidate", () -> {
            try (MegaCacheClient admin = server.client("acme-admin", "pw-acme-admin");
                 MegaCacheClient reader = server.client("acme-reader", "pw-acme-reader")) {
                admin.put("perm:doc", bytes("content"), policy(60, 60, "perm-tag"), null);
                expectEquals("content", text(reader.get("perm:doc")), "read by the read-only user");
                expectCommandError(() -> reader.set("perm:doc", bytes("changed"), null));
                expectCommandError(() -> reader.delete("perm:doc"));
                expectCommandError(() -> reader.invalidate("perm-tag"));
                expectCommandError(() -> reader.command("FLUSHDB"));
                expectEquals("content", text(admin.get("perm:doc")), "value after the refused writes");
            }
            expectEquals(403, server.send("PUT", "/v1/cache/perm%3Adoc", "{\"value\":1,\"ttl_seconds\":60}",
                "acme-reader", "pw-acme-reader").status, "HTTP PUT by the read-only user");
        });
        report.check("a prefix-scoped user is confined to its key prefix", () -> {
            try (MegaCacheClient admin = server.client("acme-admin", "pw-acme-admin");
                 MegaCacheClient scoped = server.client("acme-scoped", "pw-acme-scoped")) {
                admin.set("private:salary", bytes("secret"), null);
                scoped.set("public:page", bytes("hello"), null);
                expectEquals("hello", text(scoped.get("public:page")), "read inside the prefix");
                expectCommandError(() -> scoped.get("private:salary"));
                expectCommandError(() -> scoped.set("private:salary", bytes("overwritten"), null));
                expectCommandError(() -> scoped.mget(java.util.Arrays.asList("public:page", "private:salary")));
                expectEquals("secret", text(admin.get("private:salary")), "value outside the prefix");
            }
            expectEquals(403, server.get("/v1/cache/private%3Asalary", "acme-scoped", "pw-acme-scoped").status,
                "HTTP GET outside the prefix");
        });
        report.check("administrator-only commands are refused for ordinary users", () -> {
            try (MegaCacheClient reader = server.client("acme-reader", "pw-acme-reader")) {
                expectCommandError(() -> reader.command("MC.STATUS"));
                expectCommandError(() -> reader.command("MC.TOPOLOGY"));
                expectCommandError(() -> reader.command("MC.RECOMMENDATIONS"));
                expectCommandError(() -> reader.command("MC.BACKUP"));
            }
        });
    }

    private void tenantIsolation() {
        report.section("Tenant isolation");
        report.check("the same key holds independent values per tenant", () -> {
            try (MegaCacheClient acme = server.client("acme-admin", "pw-acme-admin");
                 MegaCacheClient globex = server.client("globex-admin", "pw-globex-admin")) {
                acme.set("shared:key", bytes("acme-value"), null);
                expect(globex.get("shared:key") == null, "globex can read a key acme wrote");
                globex.set("shared:key", bytes("globex-value"), null);
                expectEquals("acme-value", text(acme.get("shared:key")), "acme's value");
                expectEquals("globex-value", text(globex.get("shared:key")), "globex's value");
                expectEquals(1L, acme.delete("shared:key"), "acme deletes its own key");
                expectEquals("globex-value", text(globex.get("shared:key")), "globex's value after acme's delete");
            }
        });
        report.check("tag invalidation and FLUSHDB stay inside the tenant", () -> {
            try (MegaCacheClient acme = server.client("acme-admin", "pw-acme-admin");
                 MegaCacheClient globex = server.client("globex-admin", "pw-globex-admin")) {
                acme.put("iso:a", bytes("x"), policy(60, 60, "common-tag"), null);
                globex.put("iso:g", bytes("x"), policy(60, 60, "common-tag"), null);
                expectEquals(1L, acme.invalidate("common-tag"), "entries acme invalidated");
                expect(globex.get("iso:g") != null, "acme's invalidation removed a globex entry");
                long before = (Long) globex.command("DBSIZE");
                acme.command("FLUSHDB");
                expectEquals(0L, acme.command("DBSIZE"), "acme DBSIZE after its FLUSHDB");
                expectEquals(before, globex.command("DBSIZE"), "globex DBSIZE after acme's FLUSHDB");
            }
        });
        report.check("identity comes from the credentials and cannot be switched on a connection", () -> {
            try (MegaCacheClient acme = server.client("acme-admin", "pw-acme-admin");
                 MegaCacheClient globex = server.client("globex-admin", "pw-globex-admin")) {
                String acmeIdentity = text(acme.command("MC.IDENTITY"));
                String globexIdentity = text(globex.command("MC.IDENTITY"));
                expect(!acmeIdentity.equals(globexIdentity), "two tenants report the same identity");
                acme.ping();
                expectCommandError(() -> acme.command("AUTH", "globex-admin", "pw-globex-admin"));
            }
            HttpResult identity = server.get("/v1/control/identity", "acme-admin", "pw-acme-admin");
            expectEquals(200, identity.status, "HTTP identity status");
            HttpResult spoofed = server.send("GET", "/v1/cache/shared%3Akey", null, "acme-admin", "pw-acme-admin",
                "X-Tenant-Id", "globex", "X-MegaCache-Tenant", "globex");
            expectEquals(404, spoofed.status, "a tenant header must not select another tenant's data");
        });
        report.check("a tenant administrator cannot inspect another tenant", () -> {
            HttpResult own = server.get("/v1/control/status", "acme-admin", "pw-acme-admin");
            expectEquals(200, own.status, "own dashboard status");
            HttpResult other = server.get("/v1/control/status?tenant=globex", "acme-admin", "pw-acme-admin");
            expect(other.status == 403 || other.status == 404, "other tenant's dashboard returned " + other.status);
            expectEquals(403, server.get("/v1/control/tenants", "acme-admin", "pw-acme-admin").status,
                "tenant list for a tenant administrator");
            try (MegaCacheClient acme = server.client("acme-admin", "pw-acme-admin")) {
                expectCommandError(() -> acme.command("MC.CONTROL.STATUS", "globex"));
                expectCommandError(() -> acme.command("MC.BACKUP", "globex"));
            }
        });
    }

    private void quotas() {
        report.section("Tenant quotas");
        report.check("a tenant's entry quota bounds its cache", () -> {
            try (MegaCacheClient tiny = server.client("tiny-admin", "pw-tiny-admin")) {
                for (int index = 0; index < 20; index++) tiny.set("quota:k" + index, bytes("v"), null);
                expectEquals(5L, tiny.command("DBSIZE"), "DBSIZE with a 5-entry quota");
                expect(tiny.get("quota:k19") != null, "the newest key should be kept");
            }
        });
        report.check("a tenant's operation rate quota rejects the excess, then recovers", () -> {
            try (MegaCacheClient throttled = server.client("throttled-admin", "pw-throttled-admin")) {
                int accepted = 0;
                int busy = 0;
                for (int index = 0; index < 40; index++) {
                    try {
                        throttled.get("quota:rate");
                        accepted++;
                    } catch (CommandException rejected) {
                        expect(rejected.getMessage().contains("BUSY"), "unexpected rejection: " + rejected.getMessage());
                        busy++;
                    }
                }
                expect(busy > 0, "all 40 rapid operations were accepted against a burst quota of 5");
                expect(accepted > 0 && accepted <= 10, accepted + " operations were accepted against a burst quota of 5");
                expect(eventually(4000, () -> throttled.get("quota:rate")), "the tenant never recovered from throttling");
            }
        });
        report.check("a quota rejection carries the documented BUSY error code", () -> {
            try (MegaCacheClient throttled = server.client("throttled-admin", "pw-throttled-admin")) {
                CommandException rejection = null;
                for (int index = 0; index < 40 && rejection == null; index++) {
                    try {
                        throttled.get("quota:rate");
                    } catch (CommandException rejected) {
                        rejection = rejected;
                    }
                }
                expect(rejection != null, "no operation was rejected");
                expectEquals("BUSY", rejection.code, "error code of \"" + rejection.getMessage() + "\"");
            }
        });
        report.check("one tenant's throttling does not slow another tenant", () -> {
            try (MegaCacheClient throttled = server.client("throttled-admin", "pw-throttled-admin");
                 MegaCacheClient acme = server.client("acme-admin", "pw-acme-admin")) {
                for (int index = 0; index < 20; index++) {
                    try {
                        throttled.get("quota:rate");
                    } catch (CommandException ignored) {
                        // Expected once the burst is used up.
                    }
                }
                for (int index = 0; index < 50; index++) acme.set("quota:acme" + index, bytes("v"), null);
                expectEquals("v", text(acme.get("quota:acme49")), "acme's writes during globex throttling");
            }
        });
    }

    private void backupAndRestore() {
        report.section("Backup, restore and audit");
        report.check("an encrypted backup can be validated and restored over changed data", () -> {
            try (MegaCacheClient acme = server.client("acme-admin", "pw-acme-admin")) {
                acme.command("FLUSHDB");
                acme.put("backup:kept", bytes("original"), policy(600, 600, "backup-tag"), null);

                Map<String, Object> backup = operation(acme, text(acme.command("MC.BACKUP")));
                String backupId = String.valueOf(find(backup, "artifact_id"));
                expect(!"null".equals(backupId), "backup operation carries no artifact_id: " + backup);

                acme.set("backup:kept", bytes("corrupted"), null);
                acme.set("backup:added-later", bytes("x"), null);

                Map<String, Object> validation =
                    operation(acme, text(acme.command("MC.RESTORE.VALIDATE", backupId)));
                String token = String.valueOf(find(validation, "validation_token"));
                expect(!"null".equals(token), "validation carries no validation_token: " + validation);

                operation(acme, text(acme.command("MC.RESTORE", "acme", backupId, token, "acme")));
                expectEquals("original", text(acme.get("backup:kept")), "value after restore");
                expect(acme.get("backup:added-later") == null, "a key written after the backup survived the restore");
                expectEquals(1L, acme.invalidate("backup-tag"), "tags restored with the entry");
            }
        });
        report.check("a restore with a forged validation token is refused", () -> {
            try (MegaCacheClient acme = server.client("acme-admin", "pw-acme-admin")) {
                acme.set("backup:guard", bytes("live"), null);
                Map<String, Object> backup = operation(acme, text(acme.command("MC.BACKUP")));
                String backupId = String.valueOf(find(backup, "artifact_id"));
                expect(!"null".equals(backupId), "backup operation carries no artifact_id: " + backup);
                acme.set("backup:guard", bytes("newer"), null);
                boolean refused;
                try {
                    Map<String, Object> restore = Json.object(text(
                        acme.command("MC.RESTORE", "acme", backupId, "forged-token", "acme")));
                    refused = !"succeeded".equals(awaitOperation(acme, restore).get("status"));
                } catch (CommandException rejected) {
                    refused = true;
                }
                expect(refused, "a restore with a forged token succeeded");
                expectEquals("newer", text(acme.get("backup:guard")), "value after the refused restore");
            }
        });
        report.check("the audit log records the backup and never contains cache values", () -> {
            try (MegaCacheClient acme = server.client("acme-admin", "pw-acme-admin")) {
                String audit = text(acme.command("MC.AUDIT"));
                expect(audit.contains("backup"), "audit export does not mention the backup: " + audit);
                expect(!audit.contains("original") && !audit.contains("corrupted"), "audit export contains cache values");
            }
        });
        report.check("the tenant dashboard reports metered usage", () -> {
            HttpResult status = server.get("/v1/control/status", "acme-admin", "pw-acme-admin");
            expectEquals(200, status.status, "dashboard status");
            Object operations = find(status.json(), "operations");
            expect(status.body.contains("usage"), "dashboard has no usage section: " + status.body);
            expect(operations != null, "dashboard has no operations figure: " + status.body);
        });
    }

    // ------------------------------------------------------------- helpers

    /** Submits an asynchronous control operation and waits for it to succeed. */
    private static Map<String, Object> operation(MegaCacheClient client, String submitted) throws Exception {
        Map<String, Object> finished = awaitOperation(client, Json.object(submitted));
        expectEquals("succeeded", finished.get("status"), "operation " + finished);
        return finished;
    }

    private static Map<String, Object> awaitOperation(MegaCacheClient client, Map<String, Object> submitted)
        throws Exception {
        Object id = find(submitted, "operation_id");
        expect(id != null, "response carries no operation_id: " + submitted);
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (true) {
            Map<String, Object> current = Json.object(text(client.command("MC.CONTROL.OPERATION", id)));
            Object status = current.get("status");
            if ("succeeded".equals(status) || "failed".equals(status)) return current;
            expect(System.nanoTime() < deadline, "operation did not finish: " + current);
            Thread.sleep(100);
        }
    }

    /** Depth-first search for the first value stored under a field name. */
    private static Object find(Object document, String name) {
        if (document instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) document;
            if (map.get(name) != null) return map.get(name);
            for (Object value : map.values()) {
                Object found = find(value, name);
                if (found != null) return found;
            }
        } else if (document instanceof Iterable) {
            for (Object value : (Iterable<?>) document) {
                Object found = find(value, name);
                if (found != null) return found;
            }
        }
        return null;
    }

    private static String usersDocument() throws Exception {
        return "{\"version\":2,\"users\":["
            + user("acme-admin", "acme", "[\"admin\"]", "[]", "[\"tenant_admin\"]") + ","
            + user("acme-reader", "acme", "[\"read\"]", "[]", "[]") + ","
            + user("acme-scoped", "acme", "[\"read\",\"write\"]", "[\"public:\"]", "[]") + ","
            + user("globex-admin", "globex", "[\"admin\"]", "[]", "[\"tenant_admin\"]") + ","
            + user("tiny-admin", "tiny", "[\"admin\"]", "[]", "[\"tenant_admin\"]") + ","
            + user("throttled-admin", "throttled", "[\"admin\"]", "[]", "[\"tenant_admin\"]")
            + "]}";
    }

    private static String user(String name, String tenant, String permissions, String prefixes, String roles)
        throws Exception {
        return "{\"username\":\"" + name + "\",\"password_hash\":\"" + hashPassword("pw-" + name) + "\","
            + "\"permissions\":" + permissions + ",\"key_prefixes\":" + prefixes + ","
            + "\"tenant_id\":\"" + tenant + "\",\"roles\":" + roles + "}";
    }

    /** Produces the pbkdf2_sha256$iterations$salt$digest format MegaCache verifies. */
    private static String hashPassword(String password) throws Exception {
        int iterations = 100_000;
        byte[] salt = new byte[16];
        new SecureRandom().nextBytes(salt);
        byte[] digest = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256")
            .generateSecret(new PBEKeySpec(password.toCharArray(), salt, iterations, 256))
            .getEncoded();
        Base64.Encoder base64 = Base64.getEncoder();
        return "pbkdf2_sha256$" + iterations + "$" + base64.encodeToString(salt) + "$" + base64.encodeToString(digest);
    }

    private static String controlPlaneDocument() {
        return "{\"version\":1,\"default_tenant\":\"acme\",\"tenants\":["
            + tenant("acme", 1000, 1000, 2000) + ","
            + tenant("globex", 1000, 1000, 2000) + ","
            + tenant("tiny", 5, 1000, 2000) + ","
            + tenant("throttled", 100, 1, 5)
            + "]}";
    }

    private static String tenant(String id, int maxEntries, int opsPerSecond, int burst) {
        return "{\"id\":\"" + id + "\",\"display_name\":\"" + id + "\",\"quotas\":{"
            + "\"max_entries\":" + maxEntries + ",\"max_bytes\":4194304,\"max_entry_bytes\":65536,"
            + "\"ops_per_second\":" + opsPerSecond + ",\"burst_ops\":" + burst + ","
            + "\"max_connections\":50,\"origin_concurrency\":4},"
            + "\"origins\":[],\"webhooks\":[],\"regions\":[\"local-primary\"],\"primary_region\":\"local-primary\","
            + "\"deployment\":{\"version\":\"1.0.0\",\"replicas\":1,\"max_unavailable\":1,\"drain\":false},"
            + "\"backup\":{\"interval_seconds\":3600,\"retention_count\":5,\"retention_seconds\":86400},"
            + "\"disaster_recovery\":{\"rpo_seconds\":3600,\"rto_seconds\":900,\"recovery_regions\":[\"local-primary\"]},"
            + "\"retention\":{\"usage_periods\":24,\"completed_operations\":100,\"export_count\":5}}";
    }
}
