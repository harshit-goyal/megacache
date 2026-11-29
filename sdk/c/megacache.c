/* MegaCache C SDK 1.0 - see megacache.h for the API. */
#if !defined(_WIN32) && !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif
#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE
#endif

#include "megacache.h"

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#ifdef MSG_NOSIGNAL
#define MC_SEND_FLAGS MSG_NOSIGNAL
#else
#define MC_SEND_FLAGS 0
#endif

#define MC_MAX_LINE 65536
#define MC_MAX_BULK (64 * 1024 * 1024)
#define MC_MAX_ARRAY 100000
#define MC_MAX_DEPTH 32
#define MC_MAX_TAGS 100
#define MC_LOAD_WAIT_MS 30000

struct mc_client {
    char *host;
    char *username;
    char *password;
    int port;
    int timeout_ms;
    int fd;
    unsigned char input[8192];
    size_t input_position;
    size_t input_length;
    char message[512];
    char code[32];
};

typedef struct {
    char *data;
    size_t length;
    size_t capacity;
} buffer;

/* ------------------------------------------------------------- utilities */

static char *copy_string(const char *text) {
    size_t length;
    char *copy;
    if (text == NULL) return NULL;
    length = strlen(text) + 1;
    copy = (char *)malloc(length);
    if (copy != NULL) memcpy(copy, text, length);
    return copy;
}

static char *copy_bytes(const char *data, size_t length) {
    char *copy = (char *)malloc(length + 1);
    if (copy == NULL) return NULL;
    if (length > 0) memcpy(copy, data, length);
    copy[length] = '\0';
    return copy;
}

static mc_status fail(mc_client *client, mc_status status, const char *format, ...) {
    va_list arguments;
    va_start(arguments, format);
    vsnprintf(client->message, sizeof client->message, format, arguments);
    va_end(arguments);
    client->code[0] = '\0';
    return status;
}

static void disconnect(mc_client *client) {
    if (client->fd >= 0) close(client->fd);
    client->fd = -1;
    client->input_position = 0;
    client->input_length = 0;
}

static mc_status connection_failure(mc_client *client, const char *what) {
    int timed_out = errno == EAGAIN || errno == EWOULDBLOCK || errno == ETIMEDOUT;
    disconnect(client);
    return fail(client, MC_ERR_CONNECTION, "%s: %s", what,
                timed_out ? "timed out" : strerror(errno));
}

static mc_status protocol_failure(mc_client *client, const char *what) {
    disconnect(client);
    return fail(client, MC_ERR_PROTOCOL, "%s", what);
}

static int buffer_append(buffer *target, const void *data, size_t length) {
    if (target->length + length + 1 > target->capacity) {
        size_t capacity = target->capacity == 0 ? 256 : target->capacity;
        char *grown;
        while (capacity < target->length + length + 1) capacity *= 2;
        grown = (char *)realloc(target->data, capacity);
        if (grown == NULL) return 0;
        target->data = grown;
        target->capacity = capacity;
    }
    if (length > 0) memcpy(target->data + target->length, data, length);
    target->length += length;
    target->data[target->length] = '\0';
    return 1;
}

static int buffer_append_text(buffer *target, const char *text) {
    return buffer_append(target, text, strlen(text));
}

/* ------------------------------------------------------------ connection */

mc_client *mc_client_new(const mc_options *options) {
    mc_client *client = (mc_client *)calloc(1, sizeof *client);
    if (client == NULL) return NULL;
    client->fd = -1;
    client->host = copy_string(options != NULL && options->host != NULL ? options->host : "127.0.0.1");
    client->port = options != NULL && options->port > 0 ? options->port : 6380;
    client->timeout_ms = options != NULL && options->timeout_ms > 0 ? options->timeout_ms : 5000;
    if (options != NULL && options->username != NULL) client->username = copy_string(options->username);
    if (options != NULL && options->password != NULL) client->password = copy_string(options->password);
    if (client->host == NULL
        || (options != NULL && options->username != NULL && client->username == NULL)
        || (options != NULL && options->password != NULL && client->password == NULL)) {
        mc_client_free(client);
        return NULL;
    }
    return client;
}

void mc_client_free(mc_client *client) {
    if (client == NULL) return;
    disconnect(client);
    free(client->host);
    free(client->username);
    if (client->password != NULL) memset(client->password, 0, strlen(client->password));
    free(client->password);
    free(client);
}

const char *mc_error_message(const mc_client *client) {
    return client == NULL ? "client is NULL" : client->message;
}

const char *mc_error_code(const mc_client *client) {
    return client == NULL ? "" : client->code;
}

static int open_socket(mc_client *client, const struct addrinfo *address) {
    struct timeval timeout;
    struct pollfd waiter;
    int flags, error = 0, enabled = 1;
    socklen_t error_size = sizeof error;
    int fd = socket(address->ai_family, address->ai_socktype, address->ai_protocol);
    if (fd < 0) return -1;
    flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) goto failed;
    if (connect(fd, address->ai_addr, address->ai_addrlen) < 0) {
        if (errno != EINPROGRESS) goto failed;
        waiter.fd = fd;
        waiter.events = POLLOUT;
        if (poll(&waiter, 1, client->timeout_ms) <= 0) {
            errno = ETIMEDOUT;
            goto failed;
        }
        if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &error_size) < 0) goto failed;
        if (error != 0) {
            errno = error;
            goto failed;
        }
    }
    if (fcntl(fd, F_SETFL, flags) < 0) goto failed;
    timeout.tv_sec = client->timeout_ms / 1000;
    timeout.tv_usec = (client->timeout_ms % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof timeout);
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &enabled, sizeof enabled);
#ifdef SO_NOSIGPIPE
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof enabled);
#endif
    return fd;
failed:
    error = errno;
    close(fd);
    errno = error;
    return -1;
}

/* ----------------------------------------------------------------- RESP */

static mc_status send_all(mc_client *client, const char *data, size_t length) {
    size_t sent = 0;
    while (sent < length) {
        ssize_t count = send(client->fd, data + sent, length - sent, MC_SEND_FLAGS);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) return connection_failure(client, "send failed");
        sent += (size_t)count;
    }
    return MC_OK;
}

static mc_status fill_input(mc_client *client) {
    ssize_t count;
    do {
        count = recv(client->fd, client->input, sizeof client->input, 0);
    } while (count < 0 && errno == EINTR);
    if (count == 0) {
        disconnect(client);
        return fail(client, MC_ERR_CONNECTION, "server closed the connection");
    }
    if (count < 0) return connection_failure(client, "receive failed");
    client->input_position = 0;
    client->input_length = (size_t)count;
    return MC_OK;
}

static mc_status read_exact(mc_client *client, char *target, size_t length) {
    size_t done = 0;
    while (done < length) {
        size_t available;
        if (client->input_position == client->input_length) {
            mc_status status = fill_input(client);
            if (status != MC_OK) return status;
        }
        available = client->input_length - client->input_position;
        if (available > length - done) available = length - done;
        memcpy(target + done, client->input + client->input_position, available);
        client->input_position += available;
        done += available;
    }
    return MC_OK;
}

/* Reads one CRLF-terminated line without the terminator. */
static mc_status read_line(mc_client *client, buffer *line) {
    line->length = 0;
    for (;;) {
        char byte;
        mc_status status = read_exact(client, &byte, 1);
        if (status != MC_OK) return status;
        if (byte == '\n' && line->length > 0 && line->data[line->length - 1] == '\r') {
            line->length--;
            line->data[line->length] = '\0';
            return MC_OK;
        }
        if (line->length >= MC_MAX_LINE) return protocol_failure(client, "oversized RESP line");
        if (!buffer_append(line, &byte, 1)) return fail(client, MC_ERR_MEMORY, "out of memory");
    }
}

static int parse_integer(const char *text, long long *value) {
    char *end;
    if (text == NULL || *text == '\0') return 0;
    errno = 0;
    *value = strtoll(text, &end, 10);
    return errno == 0 && *end == '\0';
}

static void reply_clear(mc_reply *reply) {
    size_t index;
    if (reply == NULL) return;
    for (index = 0; index < reply->count; index++) reply_clear(&reply->items[index]);
    free(reply->items);
    free(reply->data);
    memset(reply, 0, sizeof *reply);
}

static mc_status read_reply(mc_client *client, mc_reply *reply, int depth) {
    buffer line = {NULL, 0, 0};
    char marker;
    long long number = 0;
    mc_status status;
    memset(reply, 0, sizeof *reply);
    if (depth > MC_MAX_DEPTH) return protocol_failure(client, "RESP nesting exceeds limit");
    status = read_exact(client, &marker, 1);
    if (status == MC_OK) status = read_line(client, &line);
    if (status != MC_OK) {
        free(line.data);
        return status;
    }
    if (line.data == NULL && !buffer_append(&line, "", 0)) return fail(client, MC_ERR_MEMORY, "out of memory");
    switch (marker) {
    case '+':
    case '-':
        reply->type = marker == '+' ? MC_REPLY_STATUS : MC_REPLY_ERROR;
        reply->data = line.data;
        reply->length = line.length;
        return MC_OK;
    case ':':
        if (!parse_integer(line.data, &number)) {
            free(line.data);
            return protocol_failure(client, "invalid RESP integer");
        }
        free(line.data);
        reply->type = MC_REPLY_INTEGER;
        reply->integer = number;
        return MC_OK;
    case '$': {
        char terminator[2];
        int valid = parse_integer(line.data, &number);
        free(line.data);
        if (!valid || number < -1 || number > MC_MAX_BULK) {
            return protocol_failure(client, "invalid RESP bulk length");
        }
        if (number == -1) return MC_OK;
        reply->data = (char *)malloc((size_t)number + 1);
        if (reply->data == NULL) return fail(client, MC_ERR_MEMORY, "out of memory");
        status = read_exact(client, reply->data, (size_t)number);
        if (status == MC_OK) status = read_exact(client, terminator, 2);
        if (status == MC_OK && (terminator[0] != '\r' || terminator[1] != '\n')) {
            status = protocol_failure(client, "invalid RESP bulk terminator");
        }
        if (status != MC_OK) {
            reply_clear(reply);
            return status;
        }
        reply->data[number] = '\0';
        reply->length = (size_t)number;
        reply->type = MC_REPLY_BULK;
        return MC_OK;
    }
    case '*': {
        size_t index;
        int valid = parse_integer(line.data, &number);
        free(line.data);
        if (!valid || number < -1 || number > MC_MAX_ARRAY) {
            return protocol_failure(client, "invalid RESP array length");
        }
        if (number == -1) return MC_OK;
        reply->type = MC_REPLY_ARRAY;
        if (number == 0) return MC_OK;
        reply->items = (mc_reply *)calloc((size_t)number, sizeof *reply->items);
        if (reply->items == NULL) return fail(client, MC_ERR_MEMORY, "out of memory");
        for (index = 0; index < (size_t)number; index++) {
            status = read_reply(client, &reply->items[index], depth + 1);
            if (status != MC_OK) {
                reply->count = index;
                reply_clear(reply);
                return status;
            }
            reply->count = index + 1;
        }
        return MC_OK;
    }
    default:
        free(line.data);
        return protocol_failure(client, "unknown RESP type");
    }
}

/* Sends one command on the open connection and reads its reply. */
static mc_status exchange(mc_client *client, size_t argc, const char *const *argv,
                          const size_t *lengths, mc_reply **out) {
    buffer request = {NULL, 0, 0};
    char header[32];
    mc_reply *reply;
    mc_status status;
    size_t index;
    int ok;
    snprintf(header, sizeof header, "*%lu\r\n", (unsigned long)argc);
    ok = buffer_append_text(&request, header);
    for (index = 0; ok && index < argc; index++) {
        size_t length = lengths != NULL ? lengths[index] : strlen(argv[index]);
        snprintf(header, sizeof header, "$%lu\r\n", (unsigned long)length);
        ok = buffer_append_text(&request, header)
            && buffer_append(&request, argv[index], length)
            && buffer_append(&request, "\r\n", 2);
    }
    if (!ok) {
        free(request.data);
        return fail(client, MC_ERR_MEMORY, "out of memory");
    }
    status = send_all(client, request.data, request.length);
    free(request.data);
    if (status != MC_OK) return status;

    reply = (mc_reply *)calloc(1, sizeof *reply);
    if (reply == NULL) return fail(client, MC_ERR_MEMORY, "out of memory");
    status = read_reply(client, reply, 0);
    if (status != MC_OK) {
        free(reply);
        return status;
    }
    if (reply->type == MC_REPLY_ERROR) {
        size_t code_length = strcspn(reply->data, " ");
        snprintf(client->message, sizeof client->message, "%s", reply->data);
        if (code_length >= sizeof client->code) code_length = sizeof client->code - 1;
        memcpy(client->code, reply->data, code_length);
        client->code[code_length] = '\0';
        if (client->code[0] == '\0') snprintf(client->code, sizeof client->code, "ERR");
        mc_reply_free(reply);
        return MC_ERR_COMMAND;
    }
    *out = reply;
    return MC_OK;
}

static mc_status ensure_connected(mc_client *client) {
    struct addrinfo hints, *addresses = NULL, *address;
    char port[16];
    int saved = 0;
    if (client->fd >= 0) return MC_OK;
    if (client->username != NULL && client->password == NULL) {
        return fail(client, MC_ERR_ARGUMENT, "username requires a password");
    }
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    snprintf(port, sizeof port, "%d", client->port);
    if (getaddrinfo(client->host, port, &hints, &addresses) != 0 || addresses == NULL) {
        return fail(client, MC_ERR_CONNECTION, "cannot resolve host %s", client->host);
    }
    for (address = addresses; address != NULL && client->fd < 0; address = address->ai_next) {
        client->fd = open_socket(client, address);
        if (client->fd < 0) saved = errno;
    }
    freeaddrinfo(addresses);
    if (client->fd < 0) {
        errno = saved;
        return connection_failure(client, "connect failed");
    }
    if (client->password != NULL) {
        const char *arguments[3];
        size_t count = 0;
        mc_reply *reply = NULL;
        mc_status status;
        arguments[count++] = "AUTH";
        if (client->username != NULL) arguments[count++] = client->username;
        arguments[count++] = client->password;
        status = exchange(client, count, arguments, NULL, &reply);
        if (status != MC_OK) {
            /* Keep the server's reason, but never reuse an unauthenticated socket. */
            if (client->fd >= 0) {
                close(client->fd);
                client->fd = -1;
            }
            return status;
        }
        mc_reply_free(reply);
    }
    return MC_OK;
}

mc_status mc_command(mc_client *client, size_t argc, const char *const *argv,
                     const size_t *lengths, mc_reply **reply) {
    mc_status status;
    size_t index;
    if (client == NULL) return MC_ERR_ARGUMENT;
    if (reply == NULL || argv == NULL || argc == 0) {
        return fail(client, MC_ERR_ARGUMENT, "a command needs arguments and a reply pointer");
    }
    for (index = 0; index < argc; index++) {
        if (argv[index] == NULL) return fail(client, MC_ERR_ARGUMENT, "command argument %lu is NULL", (unsigned long)index);
    }
    *reply = NULL;
    status = ensure_connected(client);
    if (status != MC_OK) return status;
    client->message[0] = '\0';
    client->code[0] = '\0';
    return exchange(client, argc, argv, lengths, reply);
}

mc_status mc_call(mc_client *client, mc_reply **reply, ...) {
    const char *arguments[64];
    size_t count = 0;
    const char *argument;
    va_list list;
    va_start(list, reply);
    while ((argument = va_arg(list, const char *)) != NULL) {
        if (count == sizeof arguments / sizeof arguments[0]) {
            va_end(list);
            return client == NULL ? MC_ERR_ARGUMENT : fail(client, MC_ERR_ARGUMENT, "too many arguments for mc_call");
        }
        arguments[count++] = argument;
    }
    va_end(list);
    return mc_command(client, count, arguments, NULL, reply);
}

void mc_reply_free(mc_reply *reply) {
    if (reply == NULL) return;
    reply_clear(reply);
    free(reply);
}

/* ---------------------------------------------------------- reply shapes */

static mc_status unexpected(mc_client *client, mc_reply *reply, const char *command) {
    mc_reply_free(reply);
    disconnect(client);
    return fail(client, MC_ERR_PROTOCOL, "unexpected %s response", command);
}

static mc_status expect_ok(mc_client *client, mc_reply *reply, const char *command) {
    if (reply->type != MC_REPLY_STATUS || strcmp(reply->data, "OK") != 0) {
        return unexpected(client, reply, command);
    }
    mc_reply_free(reply);
    return MC_OK;
}

static mc_status expect_integer(mc_client *client, mc_reply *reply, const char *command, long long *value) {
    if (reply->type != MC_REPLY_INTEGER) return unexpected(client, reply, command);
    *value = reply->integer;
    mc_reply_free(reply);
    return MC_OK;
}

/* Moves a bulk reply into a value; NIL becomes "not found". */
static int take_value(mc_reply *reply, mc_value *value) {
    memset(value, 0, sizeof *value);
    if (reply->type == MC_REPLY_NIL) return 1;
    if (reply->type != MC_REPLY_BULK) return 0;
    value->data = reply->data;
    value->length = reply->length;
    value->found = 1;
    reply->data = NULL;
    reply->length = 0;
    return 1;
}

static int reply_text_equals(const mc_reply *reply, const char *text) {
    return (reply->type == MC_REPLY_STATUS || reply->type == MC_REPLY_BULK)
        && strcmp(reply->data, text) == 0;
}

static int reply_number(const mc_reply *reply, long long *value) {
    if (reply->type == MC_REPLY_INTEGER) {
        *value = reply->integer;
        return 1;
    }
    return (reply->type == MC_REPLY_BULK || reply->type == MC_REPLY_STATUS)
        && parse_integer(reply->data, value);
}

static mc_status take_json(mc_client *client, mc_reply *reply, const char *command, char **json) {
    if (reply->type != MC_REPLY_BULK || reply->length == 0 || reply->data[0] != '{') {
        return unexpected(client, reply, command);
    }
    *json = reply->data;
    reply->data = NULL;
    mc_reply_free(reply);
    return MC_OK;
}

void mc_value_free(mc_value *value) {
    if (value == NULL) return;
    free(value->data);
    memset(value, 0, sizeof *value);
}

void mc_string_free(char *text) { free(text); }

/* ------------------------------------------------- Redis-style commands */

mc_status mc_ping(mc_client *client) {
    mc_reply *reply;
    mc_status status = mc_call(client, &reply, "PING", NULL);
    if (status != MC_OK) return status;
    if (reply->type != MC_REPLY_STATUS || strcmp(reply->data, "PONG") != 0) {
        return unexpected(client, reply, "PING");
    }
    mc_reply_free(reply);
    return MC_OK;
}

mc_status mc_get(mc_client *client, const char *key, mc_value *out) {
    mc_reply *reply;
    mc_status status;
    if (client == NULL || out == NULL) return MC_ERR_ARGUMENT;
    memset(out, 0, sizeof *out);
    if (key == NULL) return fail(client, MC_ERR_ARGUMENT, "GET needs a key");
    status = mc_call(client, &reply, "GET", key, NULL);
    if (status != MC_OK) return status;
    if (!take_value(reply, out)) return unexpected(client, reply, "GET");
    mc_reply_free(reply);
    return MC_OK;
}

mc_status mc_set(mc_client *client, const char *key, const void *data,
                 size_t length, long ttl_seconds) {
    const char *arguments[5];
    size_t lengths[5];
    char ttl[32];
    size_t count = 3;
    mc_reply *reply;
    mc_status status;
    if (client == NULL) return MC_ERR_ARGUMENT;
    if (key == NULL || (data == NULL && length > 0) || ttl_seconds < 0) {
        return fail(client, MC_ERR_ARGUMENT, "mc_set needs a key, a value and a non-negative TTL");
    }
    arguments[0] = "SET";
    lengths[0] = 3;
    arguments[1] = key;
    lengths[1] = strlen(key);
    arguments[2] = data == NULL ? "" : (const char *)data;
    lengths[2] = length;
    if (ttl_seconds > 0) {
        snprintf(ttl, sizeof ttl, "%ld", ttl_seconds);
        arguments[3] = "EX";
        lengths[3] = 2;
        arguments[4] = ttl;
        lengths[4] = strlen(ttl);
        count = 5;
    }
    status = mc_command(client, count, arguments, lengths, &reply);
    return status != MC_OK ? status : expect_ok(client, reply, "SET");
}

mc_status mc_mget(mc_client *client, const char *const *keys, size_t count, mc_value *out) {
    const char **arguments;
    mc_reply *reply;
    mc_status status;
    size_t index;
    if (client == NULL) return MC_ERR_ARGUMENT;
    if (keys == NULL || out == NULL || count == 0) return fail(client, MC_ERR_ARGUMENT, "mc_mget needs keys and room for values");
    memset(out, 0, count * sizeof *out);
    arguments = (const char **)malloc((count + 1) * sizeof *arguments);
    if (arguments == NULL) return fail(client, MC_ERR_MEMORY, "out of memory");
    arguments[0] = "MGET";
    for (index = 0; index < count; index++) arguments[index + 1] = keys[index];
    status = mc_command(client, count + 1, arguments, NULL, &reply);
    free(arguments);
    if (status != MC_OK) return status;
    if (reply->type != MC_REPLY_ARRAY || reply->count != count) return unexpected(client, reply, "MGET");
    for (index = 0; index < count; index++) {
        if (!take_value(&reply->items[index], &out[index])) {
            while (index > 0) mc_value_free(&out[--index]);
            return unexpected(client, reply, "MGET");
        }
    }
    mc_reply_free(reply);
    return MC_OK;
}

mc_status mc_mset(mc_client *client, const char *const *keys, const char *const *values, size_t count) {
    const char **arguments;
    mc_reply *reply;
    mc_status status;
    size_t index;
    if (client == NULL) return MC_ERR_ARGUMENT;
    if (keys == NULL || values == NULL || count == 0) return fail(client, MC_ERR_ARGUMENT, "mc_mset needs keys and values");
    arguments = (const char **)malloc((count * 2 + 1) * sizeof *arguments);
    if (arguments == NULL) return fail(client, MC_ERR_MEMORY, "out of memory");
    arguments[0] = "MSET";
    for (index = 0; index < count; index++) {
        arguments[index * 2 + 1] = keys[index];
        arguments[index * 2 + 2] = values[index];
    }
    status = mc_command(client, count * 2 + 1, arguments, NULL, &reply);
    free(arguments);
    return status != MC_OK ? status : expect_ok(client, reply, "MSET");
}

static mc_status integer_command(mc_client *client, const char *command, const char *key,
                                 const char *extra, long long *value) {
    mc_reply *reply;
    mc_status status;
    if (client == NULL) return MC_ERR_ARGUMENT;
    if (key == NULL) return fail(client, MC_ERR_ARGUMENT, "%s needs a key", command);
    status = mc_call(client, &reply, command, key, extra, NULL);
    return status != MC_OK ? status : expect_integer(client, reply, command, value);
}

mc_status mc_del(mc_client *client, const char *key, int *removed) {
    long long count = 0;
    mc_status status = integer_command(client, "DEL", key, NULL, &count);
    if (status == MC_OK && removed != NULL) *removed = count > 0;
    return status;
}

mc_status mc_exists(mc_client *client, const char *key, int *exists) {
    long long count = 0;
    mc_status status = integer_command(client, "EXISTS", key, NULL, &count);
    if (status == MC_OK && exists != NULL) *exists = count > 0;
    return status;
}

mc_status mc_expire(mc_client *client, const char *key, long seconds, int *applied) {
    char text[32];
    long long count = 0;
    mc_status status;
    if (client == NULL) return MC_ERR_ARGUMENT;
    if (seconds <= 0) return fail(client, MC_ERR_ARGUMENT, "mc_expire needs a positive number of seconds");
    snprintf(text, sizeof text, "%ld", seconds);
    status = integer_command(client, "EXPIRE", key, text, &count);
    if (status == MC_OK && applied != NULL) *applied = count > 0;
    return status;
}

mc_status mc_ttl(mc_client *client, const char *key, long long *seconds) {
    long long value = 0;
    mc_status status = integer_command(client, "TTL", key, NULL, &value);
    if (status == MC_OK && seconds != NULL) *seconds = value;
    return status;
}

/* --------------------------------------------------- MegaCache commands */

mc_status mc_put(mc_client *client, const char *key, const void *data, size_t length,
                 const mc_policy *policy, const char *lease_token) {
    static const mc_policy defaults = MC_POLICY_DEFAULT;
    const char *arguments[12 + MC_MAX_TAGS];
    size_t lengths[12 + MC_MAX_TAGS];
    char ttl[32], stale[32], tag_count[32];
    size_t count = 0, index;
    mc_reply *reply;
    mc_status status;
    if (client == NULL) return MC_ERR_ARGUMENT;
    if (policy == NULL) policy = &defaults;
    if (key == NULL || (data == NULL && length > 0) || policy->ttl_seconds < 0
        || policy->stale_seconds < -1 || policy->tag_count > MC_MAX_TAGS
        || (policy->tag_count > 0 && policy->tags == NULL)) {
        return fail(client, MC_ERR_ARGUMENT, "mc_put needs a key, a value and a valid policy (at most %d tags)", MC_MAX_TAGS);
    }
#define MC_ARGUMENT(text, size) do { arguments[count] = (text); lengths[count] = (size); count++; } while (0)
#define MC_TEXT(text) MC_ARGUMENT((text), strlen(text))
    MC_TEXT("MC.SET");
    MC_TEXT(key);
    MC_ARGUMENT(data == NULL ? "" : (const char *)data, length);
    if (policy->ttl_seconds > 0) {
        snprintf(ttl, sizeof ttl, "%ld", policy->ttl_seconds);
        MC_TEXT("TTL");
        MC_TEXT(ttl);
    }
    if (policy->stale_seconds >= 0) {
        snprintf(stale, sizeof stale, "%ld", policy->stale_seconds);
        MC_TEXT("STALE");
        MC_TEXT(stale);
    }
    if (policy->tag_count > 0) {
        snprintf(tag_count, sizeof tag_count, "%lu", (unsigned long)policy->tag_count);
        MC_TEXT("TAGS");
        MC_TEXT(tag_count);
        for (index = 0; index < policy->tag_count; index++) {
            if (policy->tags[index] == NULL) return fail(client, MC_ERR_ARGUMENT, "tag %lu is NULL", (unsigned long)index);
            MC_TEXT(policy->tags[index]);
        }
    }
    if (lease_token != NULL) {
        MC_TEXT("LEASE");
        MC_TEXT(lease_token);
    }
#undef MC_TEXT
#undef MC_ARGUMENT
    status = mc_command(client, count, arguments, lengths, &reply);
    return status != MC_OK ? status : expect_ok(client, reply, "MC.SET");
}

const char *mc_lease_state_name(mc_lease_state state) {
    switch (state) {
    case MC_LEASE_FRESH: return "fresh";
    case MC_LEASE_STALE: return "stale";
    case MC_LEASE_STALE_LEASE: return "stale_lease";
    case MC_LEASE_LEASE: return "lease";
    case MC_LEASE_LOADING: return "loading";
    }
    return "unknown";
}

void mc_lease_free(mc_lease *lease) {
    if (lease == NULL) return;
    mc_value_free(&lease->value);
    free(lease->token);
    memset(lease, 0, sizeof *lease);
}

mc_status mc_lease_acquire(mc_client *client, const char *key, mc_lease *out) {
    mc_reply *reply, *items;
    mc_status status;
    size_t count;
    int valid = 0;
    if (client == NULL || out == NULL) return MC_ERR_ARGUMENT;
    memset(out, 0, sizeof *out);
    if (key == NULL) return fail(client, MC_ERR_ARGUMENT, "MC.LEASE needs a key");
    status = mc_call(client, &reply, "MC.LEASE", key, "WINDOWS", NULL);
    if (status != MC_OK) return status;
    if (reply->type != MC_REPLY_ARRAY || reply->count < 2) return unexpected(client, reply, "MC.LEASE");
    items = reply->items;
    count = reply->count;
    if (reply_text_equals(&items[0], "fresh")) {
        out->state = MC_LEASE_FRESH;
        valid = (count == 2 || count == 4) && items[1].type == MC_REPLY_BULK
            && (count == 2 || (reply_number(&items[2], &out->expires_in_ms)
                               && reply_number(&items[3], &out->stale_for_ms)));
        if (valid) take_value(&items[1], &out->value);
    } else if (reply_text_equals(&items[0], "stale")) {
        out->state = MC_LEASE_STALE;
        valid = (count == 2 || count == 3) && items[1].type == MC_REPLY_BULK
            && (count == 2 || reply_number(&items[2], &out->stale_for_ms));
        if (valid) take_value(&items[1], &out->value);
    } else if (reply_text_equals(&items[0], "stale_lease")) {
        out->state = MC_LEASE_STALE_LEASE;
        valid = (count == 3 || count == 4) && items[1].type == MC_REPLY_BULK
            && (items[2].type == MC_REPLY_BULK || items[2].type == MC_REPLY_STATUS)
            && (count == 3 || reply_number(&items[3], &out->stale_for_ms));
        if (valid) {
            take_value(&items[1], &out->value);
            out->token = copy_string(items[2].data);
        }
    } else if (reply_text_equals(&items[0], "lease")) {
        out->state = MC_LEASE_LEASE;
        valid = count == 2 && (items[1].type == MC_REPLY_BULK || items[1].type == MC_REPLY_STATUS);
        if (valid) out->token = copy_string(items[1].data);
    } else if (reply_text_equals(&items[0], "loading")) {
        out->state = MC_LEASE_LOADING;
        valid = count == 2 && reply_number(&items[1], &out->retry_after_ms) && out->retry_after_ms >= 0;
    }
    if (!valid) {
        mc_lease_free(out);
        return unexpected(client, reply, "MC.LEASE");
    }
    mc_reply_free(reply);
    if ((out->state == MC_LEASE_LEASE || out->state == MC_LEASE_STALE_LEASE) && out->token == NULL) {
        mc_lease_free(out);
        return fail(client, MC_ERR_MEMORY, "out of memory");
    }
    return MC_OK;
}

mc_status mc_invalidate(mc_client *client, const char *const *tags, size_t count, long long *removed) {
    const char **arguments;
    mc_reply *reply;
    mc_status status;
    long long value = 0;
    size_t index;
    if (client == NULL) return MC_ERR_ARGUMENT;
    if (tags == NULL || count == 0) return fail(client, MC_ERR_ARGUMENT, "mc_invalidate needs at least one tag");
    arguments = (const char **)malloc((count + 1) * sizeof *arguments);
    if (arguments == NULL) return fail(client, MC_ERR_MEMORY, "out of memory");
    arguments[0] = "MC.INVALIDATE";
    for (index = 0; index < count; index++) arguments[index + 1] = tags[index];
    status = mc_command(client, count + 1, arguments, NULL, &reply);
    free(arguments);
    if (status != MC_OK) return status;
    status = expect_integer(client, reply, "MC.INVALIDATE", &value);
    if (status == MC_OK && removed != NULL) *removed = value;
    return status;
}

mc_status mc_fetch(mc_client *client, const char *key, const char *origin, const char *path,
                   int refresh, const char *traceparent, char **json) {
    const char *arguments[7];
    size_t count = 0;
    mc_reply *reply;
    mc_status status;
    if (client == NULL) return MC_ERR_ARGUMENT;
    if (key == NULL || origin == NULL || path == NULL || json == NULL) {
        return fail(client, MC_ERR_ARGUMENT, "mc_fetch needs a key, an origin, a path and a result pointer");
    }
    *json = NULL;
    arguments[count++] = "MC.FETCH";
    arguments[count++] = key;
    arguments[count++] = origin;
    arguments[count++] = path;
    if (refresh) arguments[count++] = "REFRESH";
    if (traceparent != NULL) {
        arguments[count++] = "TRACEPARENT";
        arguments[count++] = traceparent;
    }
    status = mc_command(client, count, arguments, NULL, &reply);
    return status != MC_OK ? status : take_json(client, reply, "MC.FETCH", json);
}

mc_status mc_status_json(mc_client *client, char **json) {
    mc_reply *reply;
    mc_status status;
    if (client == NULL) return MC_ERR_ARGUMENT;
    if (json == NULL) return fail(client, MC_ERR_ARGUMENT, "mc_status_json needs a result pointer");
    *json = NULL;
    status = mc_call(client, &reply, "MC.STATUS", NULL);
    return status != MC_OK ? status : take_json(client, reply, "MC.STATUS", json);
}

/* ----------------------------------------------------------- get-or-load */

static void sleep_milliseconds(long long milliseconds) {
    struct timespec interval;
    interval.tv_sec = (time_t)(milliseconds / 1000);
    interval.tv_nsec = (long)(milliseconds % 1000) * 1000000L;
    while (nanosleep(&interval, &interval) < 0 && errno == EINTR) {}
}

/* Runs the loader and stores its result under the lease. */
static mc_status load_and_store(mc_client *client, const char *key, mc_loader loader, void *context,
                                const mc_policy *policy, const char *token, mc_value *out) {
    char *data = NULL;
    size_t length = 0;
    mc_status status;
    if (loader(context, &data, &length) != 0) {
        free(data);
        return fail(client, MC_ERR_LOADER, "loader failed for key %s", key);
    }
    if (data == NULL && length > 0) return fail(client, MC_ERR_LOADER, "loader returned no data for key %s", key);
    out->data = copy_bytes(data == NULL ? "" : data, length);
    free(data);
    if (out->data == NULL) return fail(client, MC_ERR_MEMORY, "out of memory");
    out->length = length;
    out->found = 1;
    status = mc_put(client, key, out->data, out->length, policy, token);
    /* A rejected write means the lease was superseded; the loaded value is still valid to return. */
    if (status != MC_OK && status != MC_ERR_COMMAND) mc_value_free(out);
    return status == MC_ERR_COMMAND ? MC_OK : status;
}

mc_status mc_get_or_load(mc_client *client, const char *key, mc_loader loader, void *context,
                         const mc_policy *policy, mc_value *out, mc_load_state *state) {
    long long waited = 0;
    if (client == NULL || out == NULL) return MC_ERR_ARGUMENT;
    memset(out, 0, sizeof *out);
    if (key == NULL || loader == NULL) return fail(client, MC_ERR_ARGUMENT, "mc_get_or_load needs a key and a loader");
    for (;;) {
        mc_lease lease;
        mc_status status = mc_lease_acquire(client, key, &lease);
        if (status != MC_OK) return status;
        switch (lease.state) {
        case MC_LEASE_FRESH:
        case MC_LEASE_STALE:
            *out = lease.value;
            memset(&lease.value, 0, sizeof lease.value);
            if (state != NULL) *state = lease.state == MC_LEASE_FRESH ? MC_LOAD_CACHED : MC_LOAD_STALE;
            mc_lease_free(&lease);
            return MC_OK;
        case MC_LEASE_STALE_LEASE:
            status = load_and_store(client, key, loader, context, policy, lease.token, out);
            if (status == MC_ERR_LOADER) {
                *out = lease.value;
                memset(&lease.value, 0, sizeof lease.value);
                if (state != NULL) *state = MC_LOAD_STALE;
                status = MC_OK;
            } else if (status == MC_OK && state != NULL) {
                *state = MC_LOAD_LOADED;
            }
            mc_lease_free(&lease);
            return status;
        case MC_LEASE_LEASE:
            status = load_and_store(client, key, loader, context, policy, lease.token, out);
            if (status == MC_OK && state != NULL) *state = MC_LOAD_LOADED;
            mc_lease_free(&lease);
            return status;
        case MC_LEASE_LOADING: {
            long long pause = lease.retry_after_ms;
            mc_lease_free(&lease);
            if (pause < 10) pause = 10;
            if (pause > 1000) pause = 1000;
            if (waited >= MC_LOAD_WAIT_MS) {
                return fail(client, MC_ERR_TIMEOUT, "another client is still loading key %s", key);
            }
            sleep_milliseconds(pause);
            waited += pause;
            break;
        }
        }
    }
}
