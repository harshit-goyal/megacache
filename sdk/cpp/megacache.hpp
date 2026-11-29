// MegaCache C++ SDK 1.0
//
// A header-only, dependency-free RESP2 client for MegaCache. It needs C++17
// and POSIX sockets (Linux, macOS, BSD):
//
//     #include "megacache.hpp"
//     c++ -std=c++17 app.cpp -pthread -o app
//
// One Client owns one connection and may be shared between threads; commands
// are serialized. The connection opens on first use and reopens after a
// failure. This SDK has no TLS and no local (L1) cache.
#ifndef MEGACACHE_HPP
#define MEGACACHE_HPP

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/types.h>
#include <unistd.h>

namespace megacache {

inline constexpr const char* kVersion = "1.0.0";

// ------------------------------------------------------------------ errors

/// Base class of every error this SDK throws.
class Error : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

/// Network failure or timeout. The next command reconnects.
class ConnectionError : public Error {
public:
    using Error::Error;
};

/// The server sent something this SDK does not accept.
class ProtocolError : public Error {
public:
    using Error::Error;
};

/// The server rejected the command. code() is "ERR", "NOAUTH", "BUSY", ...
class CommandError : public Error {
public:
    explicit CommandError(const std::string& message)
        : Error(message), code_(message.substr(0, message.find(' '))) {
        if (code_.empty()) code_ = "ERR";
    }
    const std::string& code() const noexcept { return code_; }

private:
    std::string code_;
};

/// get_or_load gave up because another client held the refresh lease too long.
class TimeoutError : public Error {
public:
    using Error::Error;
};

// ------------------------------------------------------------------- types

struct Options {
    std::string host = "127.0.0.1";
    int port = 6380;
    std::string username;  ///< named user; requires password
    std::string password;  ///< user password, or the legacy API key alone
    std::chrono::milliseconds timeout{5000};  ///< connect, read and write
};

struct Policy {
    std::chrono::seconds ttl{60};     ///< fresh window
    std::chrono::seconds stale{300};  ///< stale window after the fresh window
    std::vector<std::string> tags;    ///< invalidation tags
    bool stale_if_error = true;       ///< get_or_load returns stale data when the loader throws
};

enum class LeaseState {
    Fresh,       ///< value is fresh: use it
    Stale,       ///< value is stale and another client is refreshing
    StaleLease,  ///< value is stale and this client must refresh it
    Lease,       ///< no value: this client must load and put it
    Loading      ///< no value: retry after retry_after
};

inline const char* to_string(LeaseState state) {
    switch (state) {
    case LeaseState::Fresh: return "fresh";
    case LeaseState::Stale: return "stale";
    case LeaseState::StaleLease: return "stale_lease";
    case LeaseState::Lease: return "lease";
    case LeaseState::Loading: return "loading";
    }
    return "unknown";
}

struct Lease {
    LeaseState state = LeaseState::Loading;
    std::optional<std::string> value;        ///< set for Fresh, Stale, StaleLease
    std::string token;                       ///< set for StaleLease and Lease
    std::chrono::milliseconds retry_after{0};  ///< set for Loading
    std::chrono::milliseconds expires_in{0};   ///< remaining fresh window for Fresh; -1 ms = no deadline
    std::chrono::milliseconds stale_for{0};    ///< remaining stale window; -1 ms = no deadline
};

enum class LoadState {
    Cached,  ///< served from MegaCache without calling the loader
    Stale,   ///< a stale value, because a refresh is running or failed
    Loaded   ///< produced by the loader
};

struct Loaded {
    std::string value;
    LoadState state = LoadState::Cached;
};

/// A raw RESP reply, for commands without a typed method.
struct Reply {
    enum class Type { Nil, Status, Error, Integer, Bulk, Array };
    Type type = Type::Nil;
    long long integer = 0;     ///< Integer
    std::string text;          ///< Status, Error, Bulk
    std::vector<Reply> items;  ///< Array
};

// ------------------------------------------------------------------ client

class Client {
public:
    explicit Client(Options options = {}) : options_(std::move(options)) {}
    ~Client() { disconnect(); }
    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;

    /// Closes the connection; the next command opens a new one.
    void close() {
        std::lock_guard<std::mutex> lock(io_mutex_);
        disconnect();
    }

    /// Sends any command. A server error reply throws CommandError.
    Reply command(const std::vector<std::string>& parts) {
        if (parts.empty()) throw std::invalid_argument("a command needs at least one part");
        std::lock_guard<std::mutex> lock(io_mutex_);
        ensure_connected();
        return exchange(parts);
    }

    // ------------------------------------------------- Redis-style commands

    void ping() {
        Reply reply = command({"PING"});
        if (reply.type != Reply::Type::Status || reply.text != "PONG") unexpected("PING");
    }

    std::optional<std::string> get(const std::string& key) { return optional_bulk(command({"GET", key}), "GET"); }

    /// Without a ttl the value has no deadline.
    void set(const std::string& key, const std::string& value,
             std::optional<std::chrono::seconds> ttl = std::nullopt) {
        std::vector<std::string> parts{"SET", key, value};
        if (ttl) {
            if (ttl->count() <= 0) throw std::invalid_argument("ttl must be positive");
            parts.push_back("EX");
            parts.push_back(std::to_string(ttl->count()));
        }
        expect_ok(command(parts), "SET");
    }

    std::vector<std::optional<std::string>> mget(const std::vector<std::string>& keys) {
        std::vector<std::string> parts{"MGET"};
        parts.insert(parts.end(), keys.begin(), keys.end());
        Reply reply = command(parts);
        if (reply.type != Reply::Type::Array || reply.items.size() != keys.size()) unexpected("MGET");
        std::vector<std::optional<std::string>> values;
        for (Reply& item : reply.items) values.push_back(optional_bulk(std::move(item), "MGET"));
        return values;
    }

    void mset(const std::vector<std::pair<std::string, std::string>>& values) {
        std::vector<std::string> parts{"MSET"};
        for (const auto& entry : values) {
            parts.push_back(entry.first);
            parts.push_back(entry.second);
        }
        expect_ok(command(parts), "MSET");
    }

    /// Returns the number of keys removed: del({"a", "b"}).
    long long del(const std::vector<std::string>& keys) { return integer(with("DEL", keys), "DEL"); }

    /// Returns the number of keys that exist: exists({"a", "b"}).
    long long exists(const std::vector<std::string>& keys) { return integer(with("EXISTS", keys), "EXISTS"); }

    /// Returns false when the key does not exist.
    bool expire(const std::string& key, std::chrono::seconds ttl) {
        if (ttl.count() <= 0) throw std::invalid_argument("ttl must be positive");
        return integer(command({"EXPIRE", key, std::to_string(ttl.count())}), "EXPIRE") > 0;
    }

    /// Seconds left; -1 for a key without a deadline, -2 for an absent key.
    long long ttl(const std::string& key) { return integer(command({"TTL", key}), "TTL"); }

    // --------------------------------------------------- MegaCache commands

    /// Stores a value with fresh and stale windows and tags. Pass the token
    /// from lease() to finish a refresh.
    void put(const std::string& key, const std::string& value, const Policy& policy = {},
             const std::string& lease_token = "") {
        if (policy.ttl.count() <= 0) throw std::invalid_argument("policy.ttl must be positive");
        if (policy.stale.count() < 0) throw std::invalid_argument("policy.stale cannot be negative");
        std::vector<std::string> parts{"MC.SET", key, value, "TTL", std::to_string(policy.ttl.count()),
                                       "STALE", std::to_string(policy.stale.count())};
        if (!policy.tags.empty()) {
            parts.push_back("TAGS");
            parts.push_back(std::to_string(policy.tags.size()));
            parts.insert(parts.end(), policy.tags.begin(), policy.tags.end());
        }
        if (!lease_token.empty()) {
            parts.push_back("LEASE");
            parts.push_back(lease_token);
        }
        expect_ok(command(parts), "MC.SET");
    }

    /// Reads a key and coordinates who refreshes it.
    Lease lease(const std::string& key) {
        Reply reply = command({"MC.LEASE", key, "WINDOWS"});
        std::vector<Reply>& items = reply.items;
        if (reply.type != Reply::Type::Array || items.size() < 2 || !is_text(items[0])) unexpected("MC.LEASE");
        const std::string& state = items[0].text;
        const std::size_t count = items.size();
        Lease lease;
        if (state == "fresh" && (count == 2 || count == 4) && items[1].type == Reply::Type::Bulk) {
            lease.state = LeaseState::Fresh;
            lease.value = std::move(items[1].text);
            if (count == 4) {
                lease.expires_in = milliseconds(items[2]);
                lease.stale_for = milliseconds(items[3]);
            }
        } else if (state == "stale" && (count == 2 || count == 3) && items[1].type == Reply::Type::Bulk) {
            lease.state = LeaseState::Stale;
            lease.value = std::move(items[1].text);
            if (count == 3) lease.stale_for = milliseconds(items[2]);
        } else if (state == "stale_lease" && (count == 3 || count == 4)
                   && items[1].type == Reply::Type::Bulk && is_text(items[2])) {
            lease.state = LeaseState::StaleLease;
            lease.value = std::move(items[1].text);
            lease.token = std::move(items[2].text);
            if (count == 4) lease.stale_for = milliseconds(items[3]);
        } else if (state == "lease" && count == 2 && is_text(items[1])) {
            lease.state = LeaseState::Lease;
            lease.token = std::move(items[1].text);
        } else if (state == "loading" && count == 2) {
            lease.state = LeaseState::Loading;
            lease.retry_after = milliseconds(items[1], 0);
        } else {
            unexpected("MC.LEASE");
        }
        return lease;
    }

    /// Removes every entry carrying any of the tags; returns how many.
    long long invalidate(const std::vector<std::string>& tags) {
        if (tags.empty()) throw std::invalid_argument("invalidate needs at least one tag");
        return integer(with("MC.INVALIDATE", tags), "MC.INVALIDATE");
    }

    /// Reads through a configured origin; returns the compact JSON document
    /// from MC.FETCH (state, origin, status_code, attempts, value, error).
    std::string fetch(const std::string& key, const std::string& origin, const std::string& path,
                      bool refresh = false, const std::string& traceparent = "") {
        std::vector<std::string> parts{"MC.FETCH", key, origin, path};
        if (refresh) parts.push_back("REFRESH");
        if (!traceparent.empty()) {
            parts.push_back("TRACEPARENT");
            parts.push_back(traceparent);
        }
        return json(command(parts), "MC.FETCH");
    }

    /// Compact JSON from MC.STATUS.
    std::string status() { return json(command({"MC.STATUS"}), "MC.STATUS"); }

    // ---------------------------------------------------------- get-or-load

    /// Returns the cached value or loads it under a refresh lease. Callers
    /// sharing this Client share one load per key, and the lease makes other
    /// clients wait for it too. A loader exception propagates and stores
    /// nothing, unless a stale value exists and policy.stale_if_error is set.
    Loaded get_or_load(const std::string& key, const std::function<std::string()>& loader,
                       const Policy& policy = {}) {
        std::shared_ptr<Flight> flight;
        bool leader = false;
        {
            std::lock_guard<std::mutex> lock(flights_mutex_);
            auto found = flights_.find(key);
            if (found == flights_.end()) {
                flight = std::make_shared<Flight>();
                flight->result = flight->promise.get_future().share();
                flights_.emplace(key, flight);
                leader = true;
            } else {
                flight = found->second;
            }
        }
        if (!leader) return flight->result.get();
        try {
            flight->promise.set_value(load(key, loader, policy));
        } catch (...) {
            flight->promise.set_exception(std::current_exception());
        }
        {
            std::lock_guard<std::mutex> lock(flights_mutex_);
            flights_.erase(key);
        }
        return flight->result.get();
    }

private:
    struct Flight {
        std::promise<Loaded> promise;
        std::shared_future<Loaded> result;
    };

    static constexpr std::size_t kMaxLine = 65536;
    static constexpr long long kMaxBulk = 64LL * 1024 * 1024;
    static constexpr long long kMaxArray = 100000;
    static constexpr int kMaxDepth = 32;

    Loaded load(const std::string& key, const std::function<std::string()>& loader, const Policy& policy) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        for (;;) {
            Lease current = lease(key);
            switch (current.state) {
            case LeaseState::Fresh:
                return {std::move(*current.value), LoadState::Cached};
            case LeaseState::Stale:
                return {std::move(*current.value), LoadState::Stale};
            case LeaseState::StaleLease:
                try {
                    return store(key, loader(), policy, current.token);
                } catch (const Error&) {
                    throw;
                } catch (...) {
                    if (!policy.stale_if_error) throw;
                    return {std::move(*current.value), LoadState::Stale};
                }
            case LeaseState::Lease:
                return store(key, loader(), policy, current.token);
            case LeaseState::Loading: {
                if (std::chrono::steady_clock::now() >= deadline) {
                    throw TimeoutError("another client is still loading key " + key);
                }
                auto pause = current.retry_after;
                if (pause < std::chrono::milliseconds(10)) pause = std::chrono::milliseconds(10);
                if (pause > std::chrono::milliseconds(1000)) pause = std::chrono::milliseconds(1000);
                std::this_thread::sleep_for(pause);
                break;
            }
            }
        }
    }

    Loaded store(const std::string& key, std::string value, const Policy& policy, const std::string& token) {
        try {
            put(key, value, policy, token);
        } catch (const CommandError&) {
            // The lease was superseded; the loaded value is still valid to return.
        }
        return {std::move(value), LoadState::Loaded};
    }

    // -------------------------------------------------------- reply helpers

    [[noreturn]] void unexpected(const std::string& command_name) {
        close();
        throw ProtocolError("unexpected " + command_name + " response");
    }

    static bool is_text(const Reply& reply) {
        return reply.type == Reply::Type::Bulk || reply.type == Reply::Type::Status;
    }

    Reply with(const char* name, const std::vector<std::string>& arguments) {
        std::vector<std::string> parts{name};
        parts.insert(parts.end(), arguments.begin(), arguments.end());
        return command(parts);
    }

    void expect_ok(const Reply& reply, const char* name) {
        if (reply.type != Reply::Type::Status || reply.text != "OK") unexpected(name);
    }

    long long integer(const Reply& reply, const char* name) {
        if (reply.type != Reply::Type::Integer) unexpected(name);
        return reply.integer;
    }

    std::optional<std::string> optional_bulk(Reply reply, const char* name) {
        if (reply.type == Reply::Type::Nil) return std::nullopt;
        if (reply.type != Reply::Type::Bulk) unexpected(name);
        return std::move(reply.text);
    }

    std::string json(Reply reply, const char* name) {
        if (reply.type != Reply::Type::Bulk || reply.text.empty() || reply.text[0] != '{') unexpected(name);
        return std::move(reply.text);
    }

    /// A window of -1 means the entry has no deadline.
    std::chrono::milliseconds milliseconds(const Reply& reply, long long minimum = -1) {
        long long value = reply.integer;
        if (reply.type != Reply::Type::Integer && !(is_text(reply) && parse_integer(reply.text, value))) {
            unexpected("MC.LEASE");
        }
        if (value < minimum) unexpected("MC.LEASE");
        return std::chrono::milliseconds(value);
    }

    static bool parse_integer(const std::string& text, long long& value) {
        if (text.empty()) return false;
        char* end = nullptr;
        errno = 0;
        value = std::strtoll(text.c_str(), &end, 10);
        return errno == 0 && *end == '\0';
    }

    // ------------------------------------------------------------ transport

    void disconnect() noexcept {
        if (fd_ >= 0) ::close(fd_);
        fd_ = -1;
        input_position_ = input_length_ = 0;
    }

    [[noreturn]] void connection_failure(const std::string& what) {
        const int error = errno;
        const bool timed_out = error == EAGAIN || error == EWOULDBLOCK || error == ETIMEDOUT;
        disconnect();
        throw ConnectionError(what + ": " + (timed_out ? "timed out" : std::strerror(error)));
    }

    [[noreturn]] void protocol_failure(const std::string& what) {
        disconnect();
        throw ProtocolError(what);
    }

    int open_socket(const addrinfo& address) {
        const int fd = ::socket(address.ai_family, address.ai_socktype, address.ai_protocol);
        if (fd < 0) return -1;
        const int flags = ::fcntl(fd, F_GETFL, 0);
        bool ok = flags >= 0 && ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
        if (ok && ::connect(fd, address.ai_addr, address.ai_addrlen) < 0) {
            ok = errno == EINPROGRESS;
            if (ok) {
                pollfd waiter{fd, POLLOUT, 0};
                int error = 0;
                socklen_t size = sizeof error;
                if (::poll(&waiter, 1, static_cast<int>(options_.timeout.count())) <= 0) {
                    errno = ETIMEDOUT;
                    ok = false;
                } else if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &size) < 0 || error != 0) {
                    if (error != 0) errno = error;
                    ok = false;
                }
            }
        }
        if (ok) ok = ::fcntl(fd, F_SETFL, flags) == 0;
        if (!ok) {
            const int error = errno;
            ::close(fd);
            errno = error;
            return -1;
        }
        timeval timeout{};
        timeout.tv_sec = static_cast<decltype(timeout.tv_sec)>(options_.timeout.count() / 1000);
        timeout.tv_usec = static_cast<decltype(timeout.tv_usec)>((options_.timeout.count() % 1000) * 1000);
        const int enabled = 1;
        ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);
        ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof timeout);
        ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &enabled, sizeof enabled);
#ifdef SO_NOSIGPIPE
        ::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof enabled);
#endif
        return fd;
    }

    void ensure_connected() {
        if (fd_ >= 0) return;
        if (!options_.username.empty() && options_.password.empty()) {
            throw std::invalid_argument("username requires a password");
        }
        addrinfo hints{};
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;
        addrinfo* addresses = nullptr;
        if (::getaddrinfo(options_.host.c_str(), std::to_string(options_.port).c_str(), &hints, &addresses) != 0
            || addresses == nullptr) {
            throw ConnectionError("cannot resolve host " + options_.host);
        }
        int saved = 0;
        for (addrinfo* address = addresses; address != nullptr && fd_ < 0; address = address->ai_next) {
            fd_ = open_socket(*address);
            if (fd_ < 0) saved = errno;
        }
        ::freeaddrinfo(addresses);
        if (fd_ < 0) {
            errno = saved;
            connection_failure("connect failed");
        }
        if (options_.password.empty()) return;
        std::vector<std::string> auth{"AUTH"};
        if (!options_.username.empty()) auth.push_back(options_.username);
        auth.push_back(options_.password);
        try {
            exchange(auth);
        } catch (...) {
            disconnect();  // never reuse an unauthenticated socket
            throw;
        }
    }

    Reply exchange(const std::vector<std::string>& parts) {
        std::string request = "*" + std::to_string(parts.size()) + "\r\n";
        for (const std::string& part : parts) {
            request += "$" + std::to_string(part.size()) + "\r\n";
            request += part;
            request += "\r\n";
        }
        std::size_t sent = 0;
        while (sent < request.size()) {
#ifdef MSG_NOSIGNAL
            const int flags = MSG_NOSIGNAL;
#else
            const int flags = 0;
#endif
            const ssize_t count = ::send(fd_, request.data() + sent, request.size() - sent, flags);
            if (count < 0 && errno == EINTR) continue;
            if (count <= 0) connection_failure("send failed");
            sent += static_cast<std::size_t>(count);
        }
        Reply reply = read_reply(0);
        if (reply.type == Reply::Type::Error) throw CommandError(reply.text);
        return reply;
    }

    void read_exact(char* target, std::size_t length) {
        std::size_t done = 0;
        while (done < length) {
            if (input_position_ == input_length_) {
                ssize_t count;
                do {
                    count = ::recv(fd_, input_, sizeof input_, 0);
                } while (count < 0 && errno == EINTR);
                if (count == 0) {
                    disconnect();
                    throw ConnectionError("server closed the connection");
                }
                if (count < 0) connection_failure("receive failed");
                input_position_ = 0;
                input_length_ = static_cast<std::size_t>(count);
            }
            const std::size_t available = std::min(input_length_ - input_position_, length - done);
            std::memcpy(target + done, input_ + input_position_, available);
            input_position_ += available;
            done += available;
        }
    }

    std::string read_line() {
        std::string line;
        for (;;) {
            char byte;
            read_exact(&byte, 1);
            if (byte == '\n' && !line.empty() && line.back() == '\r') {
                line.pop_back();
                return line;
            }
            if (line.size() >= kMaxLine) protocol_failure("oversized RESP line");
            line.push_back(byte);
        }
    }

    Reply read_reply(int depth) {
        if (depth > kMaxDepth) protocol_failure("RESP nesting exceeds limit");
        char marker;
        read_exact(&marker, 1);
        std::string line = read_line();
        Reply reply;
        long long number = 0;
        switch (marker) {
        case '+':
            reply.type = Reply::Type::Status;
            reply.text = std::move(line);
            return reply;
        case '-':
            reply.type = Reply::Type::Error;
            reply.text = std::move(line);
            return reply;
        case ':':
            if (!parse_integer(line, number)) protocol_failure("invalid RESP integer");
            reply.type = Reply::Type::Integer;
            reply.integer = number;
            return reply;
        case '$': {
            if (!parse_integer(line, number) || number < -1 || number > kMaxBulk) {
                protocol_failure("invalid RESP bulk length");
            }
            if (number == -1) return reply;
            reply.type = Reply::Type::Bulk;
            reply.text.resize(static_cast<std::size_t>(number));
            if (number > 0) read_exact(&reply.text[0], reply.text.size());
            char terminator[2];
            read_exact(terminator, 2);
            if (terminator[0] != '\r' || terminator[1] != '\n') protocol_failure("invalid RESP bulk terminator");
            return reply;
        }
        case '*':
            if (!parse_integer(line, number) || number < -1 || number > kMaxArray) {
                protocol_failure("invalid RESP array length");
            }
            if (number == -1) return reply;
            reply.type = Reply::Type::Array;
            reply.items.reserve(static_cast<std::size_t>(number));
            for (long long index = 0; index < number; index++) reply.items.push_back(read_reply(depth + 1));
            return reply;
        default:
            protocol_failure("unknown RESP type");
        }
    }

    Options options_;
    std::mutex io_mutex_;
    int fd_ = -1;
    char input_[8192];
    std::size_t input_position_ = 0;
    std::size_t input_length_ = 0;
    std::mutex flights_mutex_;
    std::map<std::string, std::shared_ptr<Flight>> flights_;
};

}  // namespace megacache

#endif  // MEGACACHE_HPP
