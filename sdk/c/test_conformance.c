/*
 * C SDK conformance test. Run it with:
 *
 *     python3 conformance/run.py --sdk c
 *
 * It uses the language-neutral values in conformance/fixtures/commands.tsv.
 */
#include "megacache.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(condition, what) \
    do { \
        if (!(condition)) { \
            fprintf(stderr, "C SDK conformance failed: %s (line %d): %s\n", what, __LINE__, \
                    mc_error_message(client)); \
            return 1; \
        } \
    } while (0)

static char fixture_names[32][64];
static char fixture_values[32][256];
static int fixture_count;

static int load_fixtures(const char *path) {
    char line[512];
    FILE *file = fopen(path, "r");
    if (file == NULL) return 0;
    while (fgets(line, sizeof line, file) != NULL && fixture_count < 32) {
        char *tab = strchr(line, '\t');
        if (line[0] == '#' || tab == NULL) continue;
        *tab = '\0';
        tab[1 + strcspn(tab + 1, "\r\n")] = '\0';
        if (strlen(line) >= sizeof fixture_names[0] || strlen(tab + 1) >= sizeof fixture_values[0]) continue;
        strcpy(fixture_names[fixture_count], line);
        strcpy(fixture_values[fixture_count], tab + 1);
        fixture_count++;
    }
    fclose(file);
    return fixture_count > 0;
}

static const char *fixture(const char *name) {
    int index;
    for (index = 0; index < fixture_count; index++) {
        if (strcmp(fixture_names[index], name) == 0) return fixture_values[index];
    }
    fprintf(stderr, "missing fixture %s\n", name);
    exit(1);
}

static int loads;

static int loader(void *context, char **data, size_t *length) {
    (void)context;
    loads++;
    *length = 6;
    *data = (char *)malloc(*length);
    if (*data == NULL) return 1;
    memcpy(*data, "loaded", *length);
    return 0;
}

static mc_client *connect_client(void) {
    mc_options options;
    memset(&options, 0, sizeof options);
    options.host = getenv("MEGACACHE_CONFORMANCE_HOST");
    options.port = atoi(getenv("MEGACACHE_CONFORMANCE_PORT"));
    return mc_client_new(&options);
}

int main(void) {
    mc_client *client, *writer;
    const char *key, *value, *second_key, *second_value, *tag, *l1_key;
    const char *keys[2], *values[1], *tags[1];
    mc_value found[2], loaded;
    mc_policy policy = MC_POLICY_DEFAULT;
    mc_lease lease;
    mc_load_state state;
    mc_reply *reply = NULL;
    long long number = 0;
    int flag = 0;
    char *json = NULL;

    if (getenv("MEGACACHE_CONFORMANCE_HOST") == NULL || getenv("MEGACACHE_CONFORMANCE_PORT") == NULL
        || getenv("MEGACACHE_FIXTURES") == NULL || !load_fixtures(getenv("MEGACACHE_FIXTURES"))) {
        fprintf(stderr, "run this through conformance/run.py --sdk c\n");
        return 2;
    }
    key = fixture("key");
    value = fixture("value");
    second_key = fixture("second_key");
    second_value = fixture("second_value");
    tag = fixture("tag");
    l1_key = fixture("l1_key");
    client = connect_client();
    writer = connect_client();

    /* Redis-style operations. */
    CHECK(mc_ping(client) == MC_OK, "PING");
    CHECK(mc_set(client, key, value, strlen(value), 0) == MC_OK, "SET");
    CHECK(mc_get(client, key, &found[0]) == MC_OK && found[0].found && strcmp(found[0].data, value) == 0, "GET");
    mc_value_free(&found[0]);
    keys[0] = second_key;
    values[0] = second_value;
    CHECK(mc_mset(client, keys, values, 1) == MC_OK, "MSET");
    keys[0] = key;
    keys[1] = second_key;
    CHECK(mc_mget(client, keys, 2, found) == MC_OK, "MGET");
    CHECK(strcmp(found[0].data, value) == 0 && strcmp(found[1].data, second_value) == 0, "MGET values");
    mc_value_free(&found[0]);
    mc_value_free(&found[1]);
    CHECK(mc_exists(client, key, &flag) == MC_OK && flag == 1, "EXISTS");
    CHECK(mc_expire(client, key, 30, &flag) == MC_OK && flag == 1, "EXPIRE");
    CHECK(mc_ttl(client, key, &number) == MC_OK && number >= 0, "TTL");
    CHECK(mc_del(client, second_key, &flag) == MC_OK && flag == 1, "DEL");

    /* MegaCache operations. */
    tags[0] = tag;
    policy.ttl_seconds = 30;
    policy.stale_seconds = 30;
    policy.tags = tags;
    policy.tag_count = 1;
    CHECK(mc_put(client, key, value, strlen(value), &policy, NULL) == MC_OK, "MC.SET");
    CHECK(mc_lease_acquire(client, key, &lease) == MC_OK, "MC.LEASE");
    CHECK(lease.state == MC_LEASE_FRESH && lease.expires_in_ms > 0 && lease.stale_for_ms > 0, "MC.LEASE windows");
    mc_lease_free(&lease);
    CHECK(mc_invalidate(client, tags, 1, &number) == MC_OK && number == 1, "MC.INVALIDATE");
    CHECK(mc_get(client, key, &found[0]) == MC_OK && !found[0].found, "GET after invalidation");
    CHECK(mc_fetch(client, fixture("fetch_key"), fixture("origin"), fixture("path"), 0,
                   fixture("traceparent"), &json) == MC_OK, "MC.FETCH");
    CHECK(strstr(json, fixture("path")) != NULL, "MC.FETCH value");
    mc_string_free(json);
    CHECK(mc_status_json(client, &json) == MC_OK && strstr(json, "\"degraded\":false") != NULL, "MC.STATUS");
    mc_string_free(json);

    /* Typed errors keep the connection usable. */
    CHECK(mc_call(client, &reply, "NOT-A-COMMAND", NULL) == MC_ERR_COMMAND, "command error status");
    CHECK(strcmp(mc_error_code(client), "ERR") == 0, "command error code");
    CHECK(mc_ping(client) == MC_OK, "PING after an error");

    /* get-or-load: one load, then the stored value, then another client's write. */
    policy.tags = NULL;
    policy.tag_count = 0;
    CHECK(mc_del(client, l1_key, &flag) == MC_OK, "DEL before load");
    CHECK(mc_get_or_load(client, l1_key, loader, NULL, &policy, &loaded, &state) == MC_OK, "get_or_load");
    CHECK(state == MC_LOAD_LOADED && strcmp(loaded.data, "loaded") == 0 && loads == 1, "first load");
    mc_value_free(&loaded);
    CHECK(mc_get_or_load(client, l1_key, loader, NULL, &policy, &loaded, &state) == MC_OK, "get_or_load again");
    CHECK(state == MC_LOAD_CACHED && loads == 1, "second call is served from cache");
    mc_value_free(&loaded);
    CHECK(mc_set(writer, l1_key, "external", 8, 0) == MC_OK, "external SET");
    CHECK(mc_get_or_load(client, l1_key, loader, NULL, &policy, &loaded, &state) == MC_OK, "get_or_load after SET");
    CHECK(strcmp(loaded.data, "external") == 0 && loads == 1, "fresh value avoids the loader");
    mc_value_free(&loaded);

    mc_client_free(writer);
    mc_client_free(client);
    printf("C SDK conformance passed\n");
    return 0;
}
