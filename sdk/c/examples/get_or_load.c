/*
 * Cache-aside with the C SDK: load a user once, then serve it from MegaCache.
 *
 *     cc -std=c99 -I.. get_or_load.c ../megacache.c -o get_or_load
 *     ./get_or_load            (needs `mc serve` on 127.0.0.1:6380)
 */
#include "megacache.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Stands in for a database query. The SDK frees the buffer it returns. */
static int load_user(void *context, char **data, size_t *length) {
    const char *user_id = (const char *)context;
    char row[128];
    snprintf(row, sizeof row, "{\"id\":%s,\"name\":\"Ada\"}", user_id);
    *length = strlen(row);
    *data = (char *)malloc(*length);
    if (*data == NULL) return 1;
    memcpy(*data, row, *length);
    printf("loaded user %s from the database\n", user_id);
    return 0;
}

int main(void) {
    const char *tags[] = {"users"};
    mc_policy policy = MC_POLICY_DEFAULT;
    mc_client *cache = mc_client_new(NULL); /* 127.0.0.1:6380 */
    mc_value user;
    long long removed = 0;
    int round;

    if (cache == NULL) return 1;
    policy.ttl_seconds = 60;    /* fresh for one minute */
    policy.stale_seconds = 300; /* then usable as stale for five more */
    policy.tags = tags;
    policy.tag_count = 1;

    for (round = 0; round < 2; round++) {
        mc_load_state state;
        if (mc_get_or_load(cache, "user:42", load_user, "42", &policy, &user, &state) != MC_OK) {
            fprintf(stderr, "cache error: %s\n", mc_error_message(cache));
            mc_client_free(cache);
            return 1;
        }
        printf("%s (%s)\n", user.data, state == MC_LOAD_LOADED ? "loaded" : "cached");
        mc_value_free(&user);
    }

    /* After the users table changes, drop every entry tagged "users". */
    if (mc_invalidate(cache, tags, 1, &removed) == MC_OK) {
        printf("invalidated %lld entries\n", removed);
    }
    mc_client_free(cache);
    return 0;
}
