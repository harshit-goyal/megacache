/*
 * MegaCache feature check through the C SDK.
 *
 * Run it with `apps/feature-check/run.sh c`; the harness supplies the servers
 * described in apps/feature-check/harness.py.
 *
 * Each check returns 1 on success. A failed check may leave a connection
 * open; the process is short lived, so the checks favor readability.
 */
#if !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#include "megacache.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define TRACEPARENT "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

static int port, managed_port;
static int passed, failed;
static char reason[1024];

#define EXPECT(condition, ...) \
    do { \
        if (!(condition)) { \
            snprintf(reason, sizeof reason, __VA_ARGS__); \
            return 0; \
        } \
    } while (0)

/* The call must succeed. */
#define OK(client, call) \
    do { \
        mc_status status_ = (call); \
        EXPECT(status_ == MC_OK, "%s failed: %s", #call, mc_error_message(client)); \
    } while (0)

/* The server must reject the call with a command error. */
#define REJECTED(client, call) \
    do { \
        mc_status status_ = (call); \
        EXPECT(status_ == MC_ERR_COMMAND, "%s should be rejected by the server (status %d: %s)", \
               #call, (int)status_, mc_error_message(client)); \
    } while (0)

static void section(const char *name) { printf("\n%s\n", name); }

static void check(const char *name, int (*body)(void)) {
    reason[0] = '\0';
    if (body()) {
        passed++;
        printf("  PASS  %s\n", name);
    } else {
        failed++;
        printf("  FAIL  %s\n        %s\n", name, reason);
    }
    fflush(stdout);
}

/* ---------------------------------------------------------------- helpers */

static mc_client *connect_as(int target_port, const char *username, const char *password) {
    mc_options options;
    memset(&options, 0, sizeof options);
    options.host = getenv("MEGACACHE_CHECK_HOST");
    options.port = target_port;
    options.username = username;
    options.password = password;
    return mc_client_new(&options);
}

static mc_client *open_client(void) { return connect_as(port, NULL, NULL); }

/* Users on the managed server are named <tenant>-<role> with password pw-<username>. */
static mc_client *tenant(const char *username) {
    char password[64];
    snprintf(password, sizeof password, "pw-%s", username);
    return connect_as(managed_port, username, password);
}

static mc_status set_text(mc_client *client, const char *key, const char *value) {
    return mc_set(client, key, value, strlen(value), 0);
}

static mc_status put_text(mc_client *client, const char *key, const char *value, long ttl, long stale,
                          const char *first_tag, const char *second_tag, const char *lease_token) {
    const char *tags[2];
    mc_policy policy = MC_POLICY_DEFAULT;
    policy.ttl_seconds = ttl;
    policy.stale_seconds = stale;
    if (first_tag != NULL) tags[policy.tag_count++] = first_tag;
    if (second_tag != NULL) tags[policy.tag_count++] = second_tag;
    policy.tags = policy.tag_count > 0 ? tags : NULL;
    return mc_put(client, key, value, strlen(value), &policy, lease_token);
}

/* 1 when the key holds exactly `expected`; expected NULL means the key must be absent. */
static int value_is(mc_client *client, const char *key, const char *expected) {
    mc_value value;
    int matches;
    if (mc_get(client, key, &value) != MC_OK) return 0;
    matches = expected == NULL
        ? !value.found
        : value.found && value.length == strlen(expected) && memcmp(value.data, expected, value.length) == 0;
    mc_value_free(&value);
    return matches;
}

static long long invalidate(mc_client *client, const char *first, const char *second) {
    const char *tags[2];
    long long removed = -1;
    size_t count = 0;
    tags[count++] = first;
    if (second != NULL) tags[count++] = second;
    return mc_invalidate(client, tags, count, &removed) == MC_OK ? removed : -1;
}

/* Lease state name, or the SDK status when the call failed. */
static const char *lease_state(mc_client *client, const char *key, mc_lease *lease) {
    mc_lease local;
    const char *name;
    if (lease == NULL) lease = &local;
    if (mc_lease_acquire(client, key, lease) != MC_OK) return mc_error_message(client);
    name = mc_lease_state_name(lease->state);
    if (lease == &local) mc_lease_free(&local);
    return name;
}

/* The MC.FETCH document, or NULL when the fetch failed. Free with mc_string_free. */
static char *fetch(mc_client *client, const char *key, const char *origin, const char *path, int refresh) {
    char *json = NULL;
    return mc_fetch(client, key, origin, path, refresh, NULL, &json) == MC_OK ? json : NULL;
}

static int has(const char *json, const char *fragment) {
    return json != NULL && strstr(json, fragment) != NULL;
}

/* The origin body is a JSON string inside the document, so its quotes are escaped. */
static int origin_version_is(const char *json, int version) {
    char fragment[48];
    snprintf(fragment, sizeof fragment, "\\\"version\\\":%d,", version);
    return has(json, fragment);
}

static long long integer_call(mc_client *client, const char *command) {
    mc_reply *reply;
    long long value;
    if (mc_call(client, &reply, command, NULL) != MC_OK) return -1;
    value = reply->type == MC_REPLY_INTEGER ? reply->integer : -1;
    mc_reply_free(reply);
    return value;
}

/* Sends a product change event; returns 1 when the outcome matches. */
static int event_outcome_is(mc_client *client, const char *event_id, int position, const char *product,
                            const char *category, const char *outcome) {
    char event[512], fragment[64];
    mc_reply *reply;
    int matches;
    snprintf(event, sizeof event,
             "{\"event_id\":\"%s\",\"source\":\"postgres\",\"stream\":\"slot\",\"position\":%d,"
             "\"operation\":\"update\",\"payload\":{\"id\":\"%s\",\"category\":\"%s\"}}",
             event_id, position, product, category);
    if (mc_call(client, &reply, "MC.EVENT", event, NULL) != MC_OK) return 0;
    snprintf(fragment, sizeof fragment, "\"outcome\":\"%s\"", outcome);
    matches = reply->type == MC_REPLY_BULK && has(reply->data, fragment);
    mc_reply_free(reply);
    return matches;
}

static void sleep_ms(int milliseconds) {
    struct timespec interval;
    interval.tv_sec = milliseconds / 1000;
    interval.tv_nsec = (long)(milliseconds % 1000) * 1000000L;
    nanosleep(&interval, NULL);
}

/* ------------------------------------------------------------------- core */

static int core_ping(void) {
    mc_client *cache = open_client();
    OK(cache, mc_ping(cache));
    mc_client_free(cache);
    return 1;
}

static int core_set_get(void) {
    mc_client *cache = open_client();
    OK(cache, set_text(cache, "core:a", "one"));
    EXPECT(value_is(cache, "core:a", "one"), "first value was not read back");
    OK(cache, set_text(cache, "core:a", "two"));
    EXPECT(value_is(cache, "core:a", "two"), "overwritten value was not read back");
    mc_client_free(cache);
    return 1;
}

static int core_missing(void) {
    mc_client *cache = open_client();
    mc_value value;
    OK(cache, mc_get(cache, "core:never-written", &value));
    EXPECT(!value.found && value.data == NULL, "expected nil for a missing key");
    mc_client_free(cache);
    return 1;
}

static int core_binary(void) {
    mc_client *cache = open_client();
    unsigned char bytes[256];
    mc_value value;
    int index;
    for (index = 0; index < 256; index++) bytes[index] = (unsigned char)index;
    OK(cache, mc_set(cache, "core:binary", bytes, sizeof bytes, 0));
    OK(cache, mc_get(cache, "core:binary", &value));
    EXPECT(value.found && value.length == sizeof bytes && memcmp(value.data, bytes, sizeof bytes) == 0,
           "binary value changed in the round trip (length %lu)", (unsigned long)value.length);
    mc_value_free(&value);
    mc_client_free(cache);
    return 1;
}

static int core_del_exists(void) {
    mc_client *cache = open_client();
    int flag = -1;
    OK(cache, set_text(cache, "core:d1", "x"));
    OK(cache, mc_exists(cache, "core:d1", &flag));
    EXPECT(flag == 1, "EXISTS on a stored key returned %d", flag);
    OK(cache, mc_del(cache, "core:d1", &flag));
    EXPECT(flag == 1, "DEL on a stored key returned %d", flag);
    OK(cache, mc_exists(cache, "core:d1", &flag));
    EXPECT(flag == 0, "EXISTS after DEL returned %d", flag);
    OK(cache, mc_del(cache, "core:d1", &flag));
    EXPECT(flag == 0, "DEL on a missing key returned %d", flag);
    mc_client_free(cache);
    return 1;
}

static int core_mset_mget(void) {
    mc_client *cache = open_client();
    const char *keys[] = {"core:m1", "core:m2"};
    const char *values[] = {"v1", "v2"};
    const char *wanted[] = {"core:m2", "core:m-missing", "core:m1"};
    mc_value found[3];
    OK(cache, mc_mset(cache, keys, values, 2));
    OK(cache, mc_mget(cache, wanted, 3, found));
    EXPECT(found[0].found && strcmp(found[0].data, "v2") == 0, "first MGET value is wrong");
    EXPECT(!found[1].found, "a missing key should be nil in MGET");
    EXPECT(found[2].found && strcmp(found[2].data, "v1") == 0, "third MGET value is wrong");
    mc_value_free(&found[0]);
    mc_value_free(&found[2]);
    mc_client_free(cache);
    return 1;
}

static int core_ttl(void) {
    mc_client *cache = open_client();
    long long ttl = 0;
    OK(cache, set_text(cache, "core:persistent", "x"));
    OK(cache, mc_ttl(cache, "core:persistent", &ttl));
    EXPECT(ttl == -1, "persistent TTL was %lld", ttl);
    OK(cache, mc_ttl(cache, "core:ttl-missing", &ttl));
    EXPECT(ttl == -2, "absent TTL was %lld", ttl);
    OK(cache, mc_set(cache, "core:expiring", "x", 1, 100));
    OK(cache, mc_ttl(cache, "core:expiring", &ttl));
    EXPECT(ttl > 90 && ttl <= 100, "TTL after SET EX 100 was %lld", ttl);
    mc_client_free(cache);
    return 1;
}

static int core_expire(void) {
    mc_client *cache = open_client();
    long long ttl = 0;
    int applied = -1;
    OK(cache, set_text(cache, "core:expire", "x"));
    OK(cache, mc_expire(cache, "core:expire", 50, &applied));
    EXPECT(applied == 1, "EXPIRE on an existing key returned %d", applied);
    OK(cache, mc_ttl(cache, "core:expire", &ttl));
    EXPECT(ttl > 40 && ttl <= 50, "TTL after EXPIRE 50 was %lld", ttl);
    OK(cache, mc_expire(cache, "core:expire-missing", 50, &applied));
    EXPECT(applied == 0, "EXPIRE on a missing key returned %d", applied);
    mc_client_free(cache);
    return 1;
}

static int core_expiry(void) {
    mc_client *cache = open_client();
    OK(cache, mc_set(cache, "core:short", "x", 1, 1));
    EXPECT(value_is(cache, "core:short", "x"), "value missing before expiry");
    sleep_ms(1300);
    EXPECT(value_is(cache, "core:short", NULL), "value still readable after its TTL");
    mc_client_free(cache);
    return 1;
}

static int core_unsupported(void) {
    mc_client *cache = open_client();
    mc_reply *reply = NULL;
    REJECTED(cache, mc_call(cache, &reply, "LPUSH", "core:list", "x", NULL));
    EXPECT(strcmp(mc_error_code(cache), "ERR") == 0, "error code was \"%s\"", mc_error_code(cache));
    OK(cache, mc_ping(cache));
    mc_client_free(cache);
    return 1;
}

/* ----------------------------------------------------------------- memory */

static int memory_oversized(void) {
    mc_client *cache = open_client();
    char *huge = (char *)calloc(1, 16384);
    REJECTED(cache, mc_set(cache, "cap:huge", huge, 16384, 0));
    free(huge);
    EXPECT(value_is(cache, "cap:huge", NULL), "rejected entry must not be stored");
    mc_client_free(cache);
    return 1;
}

static int memory_eviction(void) {
    mc_client *cache = open_client();
    mc_reply *reply = NULL;
    char key[32];
    int index;
    OK(cache, mc_call(cache, &reply, "FLUSHDB", NULL));
    mc_reply_free(reply);
    for (index = 0; index < 200; index++) {
        snprintf(key, sizeof key, "cap:k%d", index);
        OK(cache, set_text(cache, key, "v"));
    }
    EXPECT(integer_call(cache, "DBSIZE") == 200, "DBSIZE at the limit was %lld", integer_call(cache, "DBSIZE"));
    EXPECT(value_is(cache, "cap:k0", "v"), "could not touch the oldest key");
    for (index = 0; index < 50; index++) {
        snprintf(key, sizeof key, "cap:extra%d", index);
        OK(cache, set_text(cache, key, "v"));
    }
    EXPECT(integer_call(cache, "DBSIZE") == 200, "DBSIZE after 50 more writes was %lld", integer_call(cache, "DBSIZE"));
    EXPECT(value_is(cache, "cap:k0", "v"), "recently read key was evicted");
    EXPECT(value_is(cache, "cap:k1", NULL), "least recently used key was not evicted");
    OK(cache, mc_call(cache, &reply, "FLUSHDB", NULL));
    mc_reply_free(reply);
    mc_client_free(cache);
    return 1;
}

/* -------------------------------------------------------------- freshness */

static int fresh_windows(void) {
    mc_client *cache = open_client();
    mc_lease lease;
    OK(cache, put_text(cache, "fresh:a", "v1", 1, 2, NULL, NULL, NULL));
    OK(cache, mc_lease_acquire(cache, "fresh:a", &lease));
    EXPECT(lease.state == MC_LEASE_FRESH, "state inside TTL was %s", mc_lease_state_name(lease.state));
    EXPECT(lease.value.found && strcmp(lease.value.data, "v1") == 0, "fresh value is wrong");
    EXPECT(lease.expires_in_ms > 0 && lease.expires_in_ms <= 1000, "fresh window was %lld ms", lease.expires_in_ms);
    mc_lease_free(&lease);
    sleep_ms(1200);
    EXPECT(value_is(cache, "fresh:a", "v1"), "GET while stale did not return the value");
    EXPECT(strcmp(lease_state(cache, "fresh:a", NULL), "stale_lease") == 0, "state after TTL was not stale_lease");
    sleep_ms(2000);
    EXPECT(value_is(cache, "fresh:a", NULL), "value survived past its stale window");
    mc_client_free(cache);
    return 1;
}

static int fresh_stale_lease(void) {
    mc_client *first = open_client(), *second = open_client();
    mc_lease owner, follower;
    OK(first, put_text(first, "fresh:b", "old", 1, 30, NULL, NULL, NULL));
    sleep_ms(1200);
    OK(first, mc_lease_acquire(first, "fresh:b", &owner));
    EXPECT(owner.state == MC_LEASE_STALE_LEASE, "first stale reader got %s", mc_lease_state_name(owner.state));
    EXPECT(owner.token != NULL && strcmp(owner.value.data, "old") == 0, "lease owner needs the stale value and a token");
    OK(second, mc_lease_acquire(second, "fresh:b", &follower));
    EXPECT(follower.state == MC_LEASE_STALE, "second stale reader got %s", mc_lease_state_name(follower.state));
    EXPECT(strcmp(follower.value.data, "old") == 0, "follower did not get the stale value");
    OK(first, put_text(first, "fresh:b", "new", 60, 60, NULL, NULL, owner.token));
    EXPECT(strcmp(lease_state(second, "fresh:b", NULL), "fresh") == 0, "state after the refresh write was not fresh");
    EXPECT(value_is(second, "fresh:b", "new"), "refreshed value was not visible");
    mc_lease_free(&owner);
    mc_lease_free(&follower);
    mc_client_free(first);
    mc_client_free(second);
    return 1;
}

/* ----------------------------------------------------------------- leases */

static int lease_first_and_next(void) {
    mc_client *first = open_client(), *second = open_client();
    mc_lease owner, waiter;
    OK(first, mc_lease_acquire(first, "lease:a", &owner));
    EXPECT(owner.state == MC_LEASE_LEASE && owner.token != NULL, "first caller got %s", mc_lease_state_name(owner.state));
    OK(second, mc_lease_acquire(second, "lease:a", &waiter));
    EXPECT(waiter.state == MC_LEASE_LOADING, "second caller got %s", mc_lease_state_name(waiter.state));
    EXPECT(waiter.retry_after_ms > 0, "loading should include a retry interval");
    OK(first, put_text(first, "lease:a", "loaded", 60, 60, NULL, NULL, owner.token));
    EXPECT(strcmp(lease_state(second, "lease:a", NULL), "fresh") == 0, "state after the owner writes was not fresh");
    mc_lease_free(&owner);
    mc_client_free(first);
    mc_client_free(second);
    return 1;
}

static int lease_wrong_token(void) {
    mc_client *cache = open_client();
    mc_lease owner;
    OK(cache, mc_lease_acquire(cache, "lease:b", &owner));
    REJECTED(cache, put_text(cache, "lease:b", "forged", 60, 60, NULL, NULL, "not-the-token"));
    EXPECT(value_is(cache, "lease:b", NULL), "forged write must not be stored");
    OK(cache, put_text(cache, "lease:b", "real", 60, 60, NULL, NULL, owner.token));
    EXPECT(value_is(cache, "lease:b", "real"), "write with the real token was not stored");
    mc_lease_free(&owner);
    mc_client_free(cache);
    return 1;
}

static int lease_single_use(void) {
    mc_client *cache = open_client();
    mc_lease owner;
    OK(cache, mc_lease_acquire(cache, "lease:c", &owner));
    OK(cache, put_text(cache, "lease:c", "first", 60, 60, NULL, NULL, owner.token));
    REJECTED(cache, put_text(cache, "lease:c", "second", 60, 60, NULL, NULL, owner.token));
    EXPECT(value_is(cache, "lease:c", "first"), "value changed after the rejected reuse");
    mc_lease_free(&owner);
    mc_client_free(cache);
    return 1;
}

static int lease_expires(void) {
    mc_client *first = open_client(), *second = open_client();
    EXPECT(strcmp(lease_state(first, "lease:d", NULL), "lease") == 0, "first caller did not get the lease");
    EXPECT(strcmp(lease_state(second, "lease:d", NULL), "loading") == 0, "second caller was not told to wait");
    sleep_ms(2300);
    EXPECT(strcmp(lease_state(second, "lease:d", NULL), "lease") == 0, "the abandoned lease did not expire");
    mc_client_free(first);
    mc_client_free(second);
    return 1;
}

/* ------------------------------------------------------------------- tags */

static int tags_exact(void) {
    mc_client *cache = open_client();
    OK(cache, put_text(cache, "tag:p1", "x", 60, 60, "catalog", "product:1", NULL));
    OK(cache, put_text(cache, "tag:p2", "x", 60, 60, "catalog", "product:2", NULL));
    OK(cache, put_text(cache, "tag:user", "x", 60, 60, "users", NULL, NULL));
    OK(cache, set_text(cache, "tag:untagged", "x"));
    EXPECT(invalidate(cache, "product:1", NULL) == 1, "product:1 should remove one entry");
    EXPECT(value_is(cache, "tag:p1", NULL), "tag:p1 should be gone");
    EXPECT(value_is(cache, "tag:p2", "x"), "tag:p2 should remain");
    EXPECT(invalidate(cache, "catalog", NULL) == 1, "catalog should remove one entry");
    EXPECT(value_is(cache, "tag:user", "x"), "tag:user should remain");
    EXPECT(value_is(cache, "tag:untagged", "x"), "untagged key should remain");
    EXPECT(invalidate(cache, "catalog", NULL) == 0, "a second invalidation should remove nothing");
    mc_client_free(cache);
    return 1;
}

static int tags_union(void) {
    mc_client *cache = open_client();
    OK(cache, put_text(cache, "tag:u1", "x", 60, 60, "red", NULL, NULL));
    OK(cache, put_text(cache, "tag:u2", "x", 60, 60, "blue", NULL, NULL));
    OK(cache, put_text(cache, "tag:u3", "x", 60, 60, "red", "blue", NULL));
    EXPECT(invalidate(cache, "red", "blue") == 3, "red+blue should remove three entries");
    mc_client_free(cache);
    return 1;
}

/* ------------------------------------------------------------ get-or-load */

static pthread_mutex_t load_lock = PTHREAD_MUTEX_INITIALIZER;
static int load_count;

static int counting_loader(void *context, char **data, size_t *length) {
    char text[32];
    int count;
    pthread_mutex_lock(&load_lock);
    count = ++load_count;
    pthread_mutex_unlock(&load_lock);
    if (context != NULL) sleep_ms(*(int *)context);
    snprintf(text, sizeof text, "v%d", count);
    *length = strlen(text);
    *data = (char *)malloc(*length);
    if (*data == NULL) return 1;
    memcpy(*data, text, *length);
    return 0;
}

static int failing_loader(void *context, char **data, size_t *length) {
    (void)context;
    (void)data;
    (void)length;
    return 1;
}

static void *load_worker(void *result) {
    mc_client *cache = open_client();
    mc_policy policy = MC_POLICY_DEFAULT;
    mc_value value;
    int delay = 200;
    policy.ttl_seconds = 60;
    *(int *)result = mc_get_or_load(cache, "sdk:coalesce", counting_loader, &delay, &policy, &value, NULL) == MC_OK
        && value.found && strcmp(value.data, "v1") == 0;
    mc_value_free(&value);
    mc_client_free(cache);
    return NULL;
}

static int load_coalesced(void) {
    pthread_t threads[8];
    int results[8];
    int index;
    load_count = 0;
    for (index = 0; index < 8; index++) pthread_create(&threads[index], NULL, load_worker, &results[index]);
    for (index = 0; index < 8; index++) pthread_join(threads[index], NULL);
    for (index = 0; index < 8; index++) EXPECT(results[index], "caller %d did not receive the loaded value", index);
    EXPECT(load_count == 1, "the loader ran %d times", load_count);
    return 1;
}

static int load_invalidated(void) {
    mc_client *reader = open_client(), *writer = open_client();
    const char *tags[] = {"sdk-tag"};
    mc_policy policy = MC_POLICY_DEFAULT;
    mc_value value;
    mc_load_state state;
    policy.ttl_seconds = 60;
    policy.tags = tags;
    policy.tag_count = 1;
    load_count = 0;
    OK(reader, mc_get_or_load(reader, "sdk:invalidated", counting_loader, NULL, &policy, &value, &state));
    EXPECT(state == MC_LOAD_LOADED && strcmp(value.data, "v1") == 0, "first call should load v1");
    mc_value_free(&value);
    OK(reader, mc_get_or_load(reader, "sdk:invalidated", counting_loader, NULL, &policy, &value, &state));
    EXPECT(state == MC_LOAD_CACHED && strcmp(value.data, "v1") == 0, "second call should be served from cache");
    mc_value_free(&value);
    EXPECT(invalidate(writer, "sdk-tag", NULL) == 1, "the tag should invalidate one entry");
    OK(reader, mc_get_or_load(reader, "sdk:invalidated", counting_loader, NULL, &policy, &value, &state));
    EXPECT(state == MC_LOAD_LOADED && strcmp(value.data, "v2") == 0, "the call after invalidation should load v2");
    mc_value_free(&value);
    mc_client_free(reader);
    mc_client_free(writer);
    return 1;
}

static int load_failing(void) {
    mc_client *cache = open_client();
    mc_policy policy = MC_POLICY_DEFAULT;
    mc_value value;
    mc_status status;
    policy.ttl_seconds = 60;
    status = mc_get_or_load(cache, "sdk:failing", failing_loader, NULL, &policy, &value, NULL);
    EXPECT(status == MC_ERR_LOADER, "a failing loader returned status %d", (int)status);
    EXPECT(value_is(cache, "sdk:failing", NULL), "a failed load must not store a value");
    mc_client_free(cache);
    return 1;
}

/* ---------------------------------------------------------------- origins */

static int origin_cached(void) {
    mc_client *cache = open_client();
    char *first = fetch(cache, "origin:p1", "catalog", "/v1/products/1", 0);
    char *second;
    EXPECT(has(first, "\"state\":\"refreshed\""), "first fetch: %s", first ? first : mc_error_message(cache));
    EXPECT(has(first, "\"status_code\":200") && origin_version_is(first, 1), "first fetch body: %s", first);
    second = fetch(cache, "origin:p1", "catalog", "/v1/products/1", 0);
    EXPECT(has(second, "\"state\":\"fresh\"") && origin_version_is(second, 1), "second fetch: %s", second ? second : "failed");
    mc_string_free(first);
    mc_string_free(second);
    mc_client_free(cache);
    return 1;
}

static int origin_refresh(void) {
    mc_client *cache = open_client();
    char *forced = fetch(cache, "origin:p1", "catalog", "/v1/products/1", 1);
    EXPECT(has(forced, "\"state\":\"refreshed\"") && origin_version_is(forced, 2), "forced fetch: %s", forced ? forced : "failed");
    mc_string_free(forced);
    mc_client_free(cache);
    return 1;
}

static int origin_negative(void) {
    mc_client *cache = open_client();
    char *first = fetch(cache, "origin:gone", "catalog", "/v1/missing/1", 0);
    char *second;
    EXPECT(has(first, "\"state\":\"negative\"") && has(first, "\"status_code\":404"), "first fetch: %s", first ? first : "failed");
    second = fetch(cache, "origin:gone", "catalog", "/v1/missing/1", 0);
    EXPECT(has(second, "\"state\":\"negative\"") && has(second, "\"attempts\":0"), "second fetch: %s", second ? second : "failed");
    EXPECT(value_is(cache, "origin:gone", NULL), "a negative entry must look like a miss to GET");
    mc_string_free(first);
    mc_string_free(second);
    mc_client_free(cache);
    return 1;
}

static int origin_tag(void) {
    mc_client *cache = open_client();
    mc_value value;
    mc_string_free(fetch(cache, "origin:tagged", "catalog", "/v1/products/tagged", 0));
    OK(cache, mc_get(cache, "origin:tagged", &value));
    EXPECT(value.found, "plain GET of an origin value found nothing");
    mc_value_free(&value);
    EXPECT(invalidate(cache, "origin:catalog", NULL) >= 1, "the origin tag should invalidate entries");
    EXPECT(value_is(cache, "origin:tagged", NULL), "origin entry should be gone");
    mc_client_free(cache);
    return 1;
}

static int origin_stale_while_revalidate(void) {
    mc_client *cache = open_client();
    char *json = fetch(cache, "origin:swr", "swr", "/swr/1", 0);
    int attempts, refreshed = 0;
    EXPECT(has(json, "\"state\":\"refreshed\""), "first fetch: %s", json ? json : "failed");
    mc_string_free(json);
    sleep_ms(1300);
    json = fetch(cache, "origin:swr", "swr", "/swr/1", 0);
    EXPECT(has(json, "\"state\":\"stale\"") && origin_version_is(json, 1), "fetch after TTL: %s", json ? json : "failed");
    mc_string_free(json);
    for (attempts = 0; attempts < 60 && !refreshed; attempts++) {
        sleep_ms(50);
        json = fetch(cache, "origin:swr", "swr", "/swr/1", 0);
        refreshed = origin_version_is(json, 2);
        mc_string_free(json);
    }
    EXPECT(refreshed, "the background refresh never became visible");
    mc_client_free(cache);
    return 1;
}

static int origin_stale_if_error(void) {
    mc_client *cache = open_client();
    char *json = fetch(cache, "origin:sie", "sie", "/sie/1", 0);
    EXPECT(has(json, "\"state\":\"refreshed\""), "first fetch: %s", json ? json : "failed");
    mc_string_free(json);
    sleep_ms(1300);
    json = fetch(cache, "origin:sie", "sie", "/sie/1", 0);
    EXPECT(has(json, "\"state\":\"stale_if_error\"") && origin_version_is(json, 1), "fetch while the origin fails: %s", json ? json : "failed");
    mc_string_free(json);
    json = fetch(cache, "origin:sie", "sie", "/sie/1", 0);
    EXPECT(has(json, "\"state\":\"refreshed\"") && origin_version_is(json, 3), "fetch after recovery: %s", json ? json : "failed");
    mc_string_free(json);
    mc_client_free(cache);
    return 1;
}

static int origin_traceparent(void) {
    mc_client *cache = open_client();
    char *json = NULL;
    OK(cache, mc_fetch(cache, "origin:traced", "catalog", "/v1/products/traced", 0, TRACEPARENT, &json));
    EXPECT(has(json, TRACEPARENT), "the origin did not receive the traceparent: %s", json);
    mc_string_free(json);
    mc_client_free(cache);
    return 1;
}

static int origin_retried(void) {
    mc_client *cache = open_client();
    char *json = fetch(cache, "origin:retry", "retrying", "/retry/1", 0);
    EXPECT(has(json, "\"state\":\"refreshed\"") && has(json, "\"attempts\":3") && origin_version_is(json, 3),
           "fetch through the retrying origin: %s", json ? json : mc_error_message(cache));
    mc_string_free(json);
    mc_client_free(cache);
    return 1;
}

static int origin_breaker(void) {
    mc_client *cache = open_client();
    char *json = NULL;
    int attempt;
    for (attempt = 0; attempt < 3; attempt++) {
        REJECTED(cache, mc_fetch(cache, "origin:flaky", "flaky", "/flaky/1", 0, NULL, &json));
    }
    /* The origin would answer 200 now, so an error proves the breaker is open. */
    REJECTED(cache, mc_fetch(cache, "origin:flaky", "flaky", "/flaky/1", 0, NULL, &json));
    EXPECT(value_is(cache, "origin:flaky", NULL), "a failed fetch must not store a value");
    sleep_ms(1300);
    json = fetch(cache, "origin:flaky", "flaky", "/flaky/1", 0);
    EXPECT(has(json, "\"state\":\"refreshed\"") && origin_version_is(json, 4), "half-open probe: %s", json ? json : mc_error_message(cache));
    mc_string_free(json);
    mc_client_free(cache);
    return 1;
}

static int origin_request_policy(void) {
    mc_client *cache = open_client();
    char *json = NULL;
    REJECTED(cache, mc_fetch(cache, "ssrf:url", "catalog", "http://127.0.0.1/v1/x", 0, NULL, &json));
    REJECTED(cache, mc_fetch(cache, "ssrf:prefix", "catalog", "/admin/secrets", 0, NULL, &json));
    REJECTED(cache, mc_fetch(cache, "ssrf:dots", "catalog", "/v1/../admin/secrets", 0, NULL, &json));
    REJECTED(cache, mc_fetch(cache, "ssrf:unknown", "not-configured", "/v1/x", 0, NULL, &json));
    mc_client_free(cache);
    return 1;
}

/* ----------------------------------------------------------------- events */

static int events_rule(void) {
    mc_client *cache = open_client();
    OK(cache, set_text(cache, "product:7", "cached"));
    OK(cache, put_text(cache, "listing:shoes", "cached", 60, 60, "category:shoes", NULL, NULL));
    OK(cache, set_text(cache, "product:8", "untouched"));
    EXPECT(event_outcome_is(cache, "evt-1", 1, "7", "shoes", "processed"), "the event was not processed");
    EXPECT(value_is(cache, "product:7", NULL), "the changed product should be invalidated");
    EXPECT(value_is(cache, "listing:shoes", NULL), "the tagged listing should be invalidated");
    EXPECT(value_is(cache, "product:8", "untouched"), "an unrelated product was removed");
    OK(cache, set_text(cache, "product:7", "recached"));
    EXPECT(event_outcome_is(cache, "evt-1", 1, "7", "shoes", "duplicate"), "the repeated event was not a duplicate");
    EXPECT(value_is(cache, "product:7", "recached"), "the duplicate invalidated the key again");
    mc_client_free(cache);
    return 1;
}

static int events_dependency(void) {
    mc_client *cache = open_client();
    OK(cache, set_text(cache, "product:42", "cached"));
    OK(cache, set_text(cache, "page:42", "cached"));
    EXPECT(event_outcome_is(cache, "evt-2", 2, "42", "books", "processed"), "the event was not processed");
    EXPECT(value_is(cache, "product:42", NULL), "the product should be invalidated");
    EXPECT(value_is(cache, "page:42", NULL), "the dependent page should be invalidated");
    mc_client_free(cache);
    return 1;
}

/* ------------------------------------------------------------- operations */

static int operations_status(void) {
    mc_client *cache = open_client();
    char *json = NULL;
    OK(cache, mc_status_json(cache, &json));
    EXPECT(has(json, "\"degraded\":false") && has(json, "\"healthy_nodes\":3"), "status: %s", json);
    mc_string_free(json);
    mc_client_free(cache);
    return 1;
}

static int operations_explain(void) {
    mc_client *cache = open_client();
    mc_reply *reply = NULL;
    OK(cache, put_text(cache, "intel:key", "TOP-SECRET-VALUE", 60, 60, NULL, NULL, NULL));
    EXPECT(value_is(cache, "intel:key", "TOP-SECRET-VALUE"), "could not read the key back");
    OK(cache, mc_call(cache, &reply, "MC.EXPLAIN", "intel:key", NULL));
    EXPECT(reply->type == MC_REPLY_BULK && has(reply->data, "\"state\":\"fresh\""), "explain: %s", reply->data);
    EXPECT(!has(reply->data, "TOP-SECRET-VALUE"), "explain leaked the cached value");
    mc_reply_free(reply);
    mc_client_free(cache);
    return 1;
}

/* ---------------------------------------------------------------- managed */

static int managed_credentials(void) {
    mc_client *anonymous = connect_as(managed_port, NULL, NULL);
    mc_client *wrong = connect_as(managed_port, "acme-admin", "not-the-password");
    mc_client *admin = tenant("acme-admin");
    mc_value value;
    REJECTED(anonymous, mc_get(anonymous, "auth:key", &value));
    EXPECT(strcmp(mc_error_code(anonymous), "NOAUTH") == 0, "error code without credentials was \"%s\"", mc_error_code(anonymous));
    REJECTED(wrong, mc_ping(wrong));
    EXPECT(strcmp(mc_error_code(wrong), "WRONGPASS") == 0, "error code for a wrong password was \"%s\"", mc_error_code(wrong));
    OK(admin, set_text(admin, "auth:key", "ok"));
    EXPECT(value_is(admin, "auth:key", "ok"), "authenticated round trip failed");
    mc_client_free(anonymous);
    mc_client_free(wrong);
    mc_client_free(admin);
    return 1;
}

static int managed_read_only(void) {
    mc_client *admin = tenant("acme-admin"), *reader = tenant("acme-reader");
    const char *tags[] = {"perm-tag"};
    long long removed;
    int flag;
    OK(admin, put_text(admin, "perm:doc", "content", 60, 60, "perm-tag", NULL, NULL));
    EXPECT(value_is(reader, "perm:doc", "content"), "the read-only user could not read");
    REJECTED(reader, set_text(reader, "perm:doc", "changed"));
    REJECTED(reader, mc_del(reader, "perm:doc", &flag));
    REJECTED(reader, mc_invalidate(reader, tags, 1, &removed));
    EXPECT(value_is(admin, "perm:doc", "content"), "value changed after the refused writes");
    mc_client_free(admin);
    mc_client_free(reader);
    return 1;
}

static int managed_prefix(void) {
    mc_client *admin = tenant("acme-admin"), *scoped = tenant("acme-scoped");
    mc_value value;
    OK(admin, set_text(admin, "private:salary", "secret"));
    OK(scoped, set_text(scoped, "public:page", "hello"));
    EXPECT(value_is(scoped, "public:page", "hello"), "read inside the prefix failed");
    REJECTED(scoped, mc_get(scoped, "private:salary", &value));
    REJECTED(scoped, set_text(scoped, "private:salary", "overwritten"));
    EXPECT(value_is(admin, "private:salary", "secret"), "value outside the prefix changed");
    mc_client_free(admin);
    mc_client_free(scoped);
    return 1;
}

static int managed_isolation(void) {
    mc_client *acme = tenant("acme-admin"), *globex = tenant("globex-admin");
    OK(acme, set_text(acme, "shared:key", "acme-value"));
    EXPECT(value_is(globex, "shared:key", NULL), "globex can read a key acme wrote");
    OK(globex, set_text(globex, "shared:key", "globex-value"));
    EXPECT(value_is(acme, "shared:key", "acme-value"), "acme's value was overwritten");
    OK(acme, put_text(acme, "iso:a", "x", 60, 60, "common-tag", NULL, NULL));
    OK(globex, put_text(globex, "iso:g", "x", 60, 60, "common-tag", NULL, NULL));
    EXPECT(invalidate(acme, "common-tag", NULL) == 1, "acme should invalidate exactly its own entry");
    EXPECT(value_is(globex, "iso:g", "x"), "acme's invalidation removed a globex entry");
    mc_client_free(acme);
    mc_client_free(globex);
    return 1;
}

static int managed_quota(void) {
    mc_client *throttled = tenant("throttled-admin");
    mc_status status = MC_OK;
    mc_value value;
    int attempt;
    for (attempt = 0; attempt < 40 && status == MC_OK; attempt++) {
        status = mc_get(throttled, "quota:rate", &value);
        mc_value_free(&value);
    }
    EXPECT(status == MC_ERR_COMMAND, "40 rapid operations were accepted against a burst quota of 5");
    EXPECT(strcmp(mc_error_code(throttled), "BUSY") == 0, "error code was \"%s\"", mc_error_code(throttled));
    mc_client_free(throttled);
    return 1;
}

int main(void) {
    const char *open_port = getenv("MEGACACHE_CHECK_PORT");
    const char *tenant_port = getenv("MEGACACHE_CHECK_MANAGED_PORT");
    if (open_port == NULL || tenant_port == NULL) {
        fprintf(stderr, "run this through apps/feature-check/run.sh c\n");
        return 2;
    }
    port = atoi(open_port);
    managed_port = atoi(tenant_port);
    printf("MegaCache feature check (C SDK)\n");

    section("Core cache commands");
    check("PING answers PONG", core_ping);
    check("SET then GET returns the value; overwrite replaces it", core_set_get);
    check("GET of a missing key returns nil", core_missing);
    check("values are binary safe", core_binary);
    check("DEL and EXISTS count keys", core_del_exists);
    check("MSET then MGET keeps request order and nil for missing", core_mset_mget);
    check("TTL is -1 for persistent, -2 for absent, positive after SET EX", core_ttl);
    check("EXPIRE sets a deadline on an existing key only", core_expire);
    check("a key with SET EX 1 is gone after it expires", core_expiry);
    check("an unsupported command is a typed error and the connection survives", core_unsupported);

    section("Bounded memory");
    check("an entry above the per-entry byte limit is rejected", memory_oversized);
    check("LRU eviction keeps the entry count at the limit and keeps recently read keys", memory_eviction);

    section("Fresh and stale windows");
    check("an entry moves fresh -> stale -> miss as its windows pass", fresh_windows);
    check("a stale read hands one caller a refresh lease; others keep getting stale", fresh_stale_lease);

    section("Refresh leases (stampede prevention)");
    check("on a miss the first caller gets the lease, the next is told to wait", lease_first_and_next);
    check("a write with a wrong lease token is rejected and stores nothing", lease_wrong_token);
    check("a lease token can be used for one write only", lease_single_use);
    check("an abandoned lease expires and another caller can take over", lease_expires);

    section("Tag invalidation");
    check("invalidating a tag removes exactly the entries carrying it", tags_exact);
    check("several tags in one call remove the union once", tags_union);

    section("SDK mc_get_or_load");
    check("8 threads with their own clients run the loader once", load_coalesced);
    check("tag invalidation by another client forces the next load", load_invalidated);
    check("a failing loader reports MC_ERR_LOADER and caches nothing", load_failing);

    section("Read-through HTTP origins");
    check("first fetch contacts the origin, the second is served from cache", origin_cached);
    check("REFRESH bypasses the fresh value", origin_refresh);
    check("a 404 is cached as a negative entry and reads as a miss", origin_negative);
    check("an origin value is readable with GET and removable by the origin tag", origin_tag);
    check("stale-while-revalidate returns stale at once and refreshes in the background", origin_stale_while_revalidate);
    check("stale-if-error serves the old value only while the origin fails", origin_stale_if_error);
    check("traceparent is forwarded to the origin", origin_traceparent);

    section("Origin protection");
    check("a transient failure is retried within the retry limit", origin_retried);
    check("the circuit breaker opens after repeated failures, then recovers", origin_breaker);
    check("URLs, disallowed paths, dot segments and unknown origins are rejected", origin_request_policy);

    section("Freshness events");
    check("a change event invalidates its keys and tags; a repeat is a duplicate", events_rule);
    check("a dependency edge also invalidates the derived key", events_dependency);

    section("Cluster view and intelligence");
    check("MC.STATUS reports three healthy logical nodes", operations_status);
    check("MC.EXPLAIN describes a key without leaking its value", operations_explain);

    section("Authentication, permissions and tenants");
    check("missing and wrong credentials are refused; valid ones work", managed_credentials);
    check("a read-only user can read but not write, delete or invalidate", managed_read_only);
    check("a prefix-scoped user is confined to its key prefix", managed_prefix);
    check("tenants have independent keys and tags", managed_isolation);
    check("an operation-rate quota rejects the excess with a BUSY error", managed_quota);

    printf("\n%d passed, %d failed\n", passed, failed);
    return failed == 0 ? 0 : 1;
}
