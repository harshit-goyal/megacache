/*
 * MegaCache C SDK 1.0
 *
 * A dependency-free RESP2 client for MegaCache. It needs C99 and POSIX
 * sockets (Linux, macOS, BSD). Compile megacache.c with your program:
 *
 *     cc -std=c99 app.c megacache.c -o app
 *
 * A client owns one connection and is not thread safe: use one client per
 * thread. The connection opens on first use and reopens after a failure.
 * This SDK has no TLS and no local (L1) cache.
 */
#ifndef MEGACACHE_H
#define MEGACACHE_H

#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

#define MEGACACHE_VERSION "1.0.0"

typedef enum {
    MC_OK = 0,
    MC_ERR_ARGUMENT,   /* an argument was missing or out of range */
    MC_ERR_CONNECTION, /* network failure or timeout */
    MC_ERR_PROTOCOL,   /* the server sent something this SDK does not accept */
    MC_ERR_COMMAND,    /* the server rejected the command; see mc_error_code */
    MC_ERR_LOADER,     /* the mc_get_or_load callback failed */
    MC_ERR_TIMEOUT,    /* another client held the refresh lease for too long */
    MC_ERR_MEMORY      /* allocation failed */
} mc_status;

typedef struct mc_client mc_client;

/* Zero-initialize, then set what differs from the defaults. */
typedef struct {
    const char *host;     /* default "127.0.0.1" */
    int port;             /* default 6380 */
    const char *username; /* named user; requires password */
    const char *password; /* user password, or the legacy API key alone */
    int timeout_ms;       /* connect/read/write timeout; default 5000 */
} mc_options;

/* Returns NULL only when memory is exhausted. No network I/O happens here. */
mc_client *mc_client_new(const mc_options *options);
void mc_client_free(mc_client *client);

/* Describe the most recent failure on this client. Never NULL. */
const char *mc_error_message(const mc_client *client);
/* Server error code after MC_ERR_COMMAND, such as "ERR", "NOAUTH", "BUSY". */
const char *mc_error_code(const mc_client *client);

/* ------------------------------------------------------------ values */

/* A binary-safe value. data has length bytes plus a terminating NUL. */
typedef struct {
    char *data;
    size_t length;
    int found; /* 0 when the key was absent; data is then NULL */
} mc_value;

void mc_value_free(mc_value *value);

/* ------------------------------------------------- Redis-style commands */

mc_status mc_ping(mc_client *client);
mc_status mc_get(mc_client *client, const char *key, mc_value *out);
/* ttl_seconds 0 stores the value without a deadline. */
mc_status mc_set(mc_client *client, const char *key, const void *data,
                 size_t length, long ttl_seconds);
/* out must have room for count values; free each with mc_value_free. */
mc_status mc_mget(mc_client *client, const char *const *keys, size_t count,
                  mc_value *out);
mc_status mc_mset(mc_client *client, const char *const *keys,
                  const char *const *values, size_t count);
mc_status mc_del(mc_client *client, const char *key, int *removed);
mc_status mc_exists(mc_client *client, const char *key, int *exists);
mc_status mc_expire(mc_client *client, const char *key, long seconds,
                    int *applied);
/* -1 for a key without a deadline, -2 for an absent key. */
mc_status mc_ttl(mc_client *client, const char *key, long long *seconds);

/* --------------------------------------------------- MegaCache commands */

typedef struct {
    long ttl_seconds;         /* fresh window; 0 uses the server default */
    long stale_seconds;       /* stale window; -1 uses the server default */
    const char *const *tags;  /* invalidation tags, or NULL */
    size_t tag_count;
} mc_policy;

/* Server defaults for both windows and no tags. */
#define MC_POLICY_DEFAULT { 0, -1, NULL, 0 }

/* lease_token may be NULL; pass the token from mc_lease to finish a refresh. */
mc_status mc_put(mc_client *client, const char *key, const void *data,
                 size_t length, const mc_policy *policy,
                 const char *lease_token);

typedef enum {
    MC_LEASE_FRESH,       /* value is fresh: use it */
    MC_LEASE_STALE,       /* value is stale and another client is refreshing */
    MC_LEASE_STALE_LEASE, /* value is stale and this client must refresh it */
    MC_LEASE_LEASE,       /* no value: this client must load and mc_put it */
    MC_LEASE_LOADING      /* no value: retry after retry_after_ms */
} mc_lease_state;

typedef struct {
    mc_lease_state state;
    mc_value value;           /* found for FRESH, STALE, STALE_LEASE */
    char *token;              /* set for STALE_LEASE and LEASE */
    long long retry_after_ms; /* set for LOADING */
    long long expires_in_ms;  /* remaining fresh window for FRESH; -1 = no deadline */
    long long stale_for_ms;   /* remaining stale window; -1 = no deadline */
} mc_lease;

mc_status mc_lease_acquire(mc_client *client, const char *key, mc_lease *out);
void mc_lease_free(mc_lease *lease);
const char *mc_lease_state_name(mc_lease_state state);

mc_status mc_invalidate(mc_client *client, const char *const *tags,
                        size_t count, long long *removed);

/*
 * Read through a configured origin. On success *json is the compact JSON
 * document from MC.FETCH; release it with mc_string_free. traceparent may
 * be NULL.
 */
mc_status mc_fetch(mc_client *client, const char *key, const char *origin,
                   const char *path, int refresh, const char *traceparent,
                   char **json);
/* Compact JSON from MC.STATUS; release it with mc_string_free. */
mc_status mc_status_json(mc_client *client, char **json);
void mc_string_free(char *text);

/* ----------------------------------------------------------- get-or-load */

/*
 * Produces the value for a missing or stale key. Return 0 and set *data to a
 * malloc'd buffer of *length bytes (the SDK frees it), or return non-zero to
 * report failure.
 */
typedef int (*mc_loader)(void *context, char **data, size_t *length);

typedef enum {
    MC_LOAD_CACHED, /* served from MegaCache without calling the loader */
    MC_LOAD_STALE,  /* a stale value, because a refresh is running or failed */
    MC_LOAD_LOADED  /* produced by the loader and stored */
} mc_load_state;

/*
 * Returns the cached value or loads it under a refresh lease, so that
 * concurrent clients run the loader once. A failed loader returns the stale
 * value when one exists and MC_ERR_LOADER otherwise; nothing is stored.
 * state may be NULL.
 */
mc_status mc_get_or_load(mc_client *client, const char *key, mc_loader loader,
                         void *context, const mc_policy *policy,
                         mc_value *out, mc_load_state *state);

/* ------------------------------------------------------- generic access */

typedef enum {
    MC_REPLY_NIL,
    MC_REPLY_STATUS,  /* simple string such as OK */
    MC_REPLY_ERROR,   /* only nested inside an array */
    MC_REPLY_INTEGER,
    MC_REPLY_BULK,    /* binary-safe string */
    MC_REPLY_ARRAY
} mc_reply_type;

typedef struct mc_reply {
    mc_reply_type type;
    long long integer;      /* MC_REPLY_INTEGER */
    char *data;             /* STATUS, ERROR, BULK; NUL terminated */
    size_t length;
    struct mc_reply *items; /* MC_REPLY_ARRAY */
    size_t count;
} mc_reply;

/* Sends any command. lengths may be NULL when every argument is a C string. */
mc_status mc_command(mc_client *client, size_t argc, const char *const *argv,
                     const size_t *lengths, mc_reply **reply);
/* Same, with C-string arguments ended by NULL: mc_call(c, &r, "DBSIZE", NULL) */
mc_status mc_call(mc_client *client, mc_reply **reply, ...);
void mc_reply_free(mc_reply *reply);

#ifdef __cplusplus
}
#endif

#endif /* MEGACACHE_H */
