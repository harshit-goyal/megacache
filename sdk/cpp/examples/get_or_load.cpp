// Cache-aside with the C++ SDK: load a user once, then serve it from MegaCache.
//
//     c++ -std=c++17 -I.. get_or_load.cpp -pthread -o get_or_load
//     ./get_or_load            (needs `mc serve` on 127.0.0.1:6380)
#include "megacache.hpp"

#include <iostream>

// Stands in for a database query.
std::string load_user(int user_id) {
    std::cout << "loaded user " << user_id << " from the database\n";
    return "{\"id\":" + std::to_string(user_id) + ",\"name\":\"Ada\"}";
}

int main() {
    megacache::Client cache;  // 127.0.0.1:6380
    megacache::Policy policy;
    policy.ttl = std::chrono::seconds(60);     // fresh for one minute
    policy.stale = std::chrono::seconds(300);  // then usable as stale for five more
    policy.tags = {"users"};

    try {
        for (int round = 0; round < 2; round++) {
            const megacache::Loaded user = cache.get_or_load("user:42", [] { return load_user(42); }, policy);
            std::cout << user.value << (user.state == megacache::LoadState::Loaded ? " (loaded)" : " (cached)") << "\n";
        }
        // After the users table changes, drop every entry tagged "users".
        std::cout << "invalidated " << cache.invalidate({"users"}) << " entries\n";
    } catch (const megacache::CommandError& error) {
        std::cerr << "server rejected the command (" << error.code() << "): " << error.what() << "\n";
        return 1;
    } catch (const megacache::Error& error) {
        std::cerr << "cache error: " << error.what() << "\n";
        return 1;
    }
    return 0;
}
