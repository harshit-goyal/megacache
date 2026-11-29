// C++ SDK conformance test. Run it with:
//
//     python3 conformance/run.py --sdk cpp
//
// It uses the language-neutral values in conformance/fixtures/commands.tsv.
#include "megacache.hpp"

#include <atomic>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <map>
#include <string>
#include <thread>
#include <vector>

namespace {

void check(bool condition, const std::string& what) {
    if (!condition) throw std::runtime_error(what);
}

std::map<std::string, std::string> fixtures() {
    std::map<std::string, std::string> values;
    std::ifstream file(std::getenv("MEGACACHE_FIXTURES"));
    std::string line;
    while (std::getline(file, line)) {
        const auto tab = line.find('\t');
        if (line.empty() || line[0] == '#' || tab == std::string::npos) continue;
        values[line.substr(0, tab)] = line.substr(tab + 1);
    }
    return values;
}

megacache::Options options() {
    megacache::Options result;
    result.host = std::getenv("MEGACACHE_CONFORMANCE_HOST");
    result.port = std::atoi(std::getenv("MEGACACHE_CONFORMANCE_PORT"));
    return result;
}

void run() {
    auto v = fixtures();
    megacache::Client client(options());
    megacache::Policy policy;
    policy.ttl = std::chrono::seconds(30);
    policy.stale = std::chrono::seconds(30);

    // Redis-style operations.
    client.ping();
    client.set(v["key"], v["value"]);
    check(client.get(v["key"]) == v["value"], "GET");
    client.mset({{v["second_key"], v["second_value"]}});
    const auto found = client.mget({v["key"], v["second_key"]});
    check(found.size() == 2 && found[0] == v["value"] && found[1] == v["second_value"], "MGET");
    check(client.exists({v["key"], v["second_key"]}) == 2, "EXISTS");
    check(client.expire(v["key"], std::chrono::seconds(30)), "EXPIRE");
    check(client.ttl(v["key"]) >= 0, "TTL");
    check(client.del({v["second_key"]}) == 1, "DEL");

    // MegaCache operations.
    megacache::Policy tagged = policy;
    tagged.tags = {v["tag"]};
    client.put(v["key"], v["value"], tagged);
    const megacache::Lease lease = client.lease(v["key"]);
    check(lease.state == megacache::LeaseState::Fresh, "MC.LEASE state");
    check(lease.expires_in.count() > 0 && lease.stale_for.count() > 0, "MC.LEASE windows");
    check(client.invalidate({v["tag"]}) == 1, "MC.INVALIDATE");
    check(!client.get(v["key"]), "GET after invalidation");
    const std::string fetched = client.fetch(v["fetch_key"], v["origin"], v["path"], false, v["traceparent"]);
    check(fetched.find(v["path"]) != std::string::npos, "MC.FETCH value");
    check(client.status().find("\"degraded\":false") != std::string::npos, "MC.STATUS");

    // Typed errors keep the connection usable.
    try {
        client.command({"NOT-A-COMMAND"});
        check(false, "an unknown command should throw");
    } catch (const megacache::CommandError& error) {
        check(error.code() == "ERR", "command error code");
    }
    client.ping();

    // get-or-load: two threads share one load, then another client's write is seen.
    client.del({v["l1_key"]});
    std::atomic<int> loads{0}, correct{0};
    std::vector<std::thread> threads;
    for (int index = 0; index < 2; index++) {
        threads.emplace_back([&] {
            const auto loaded = client.get_or_load(v["l1_key"], [&] {
                loads++;
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                return std::string("loaded");
            }, policy);
            if (loaded.value == "loaded") correct++;
        });
    }
    for (auto& thread : threads) thread.join();
    check(correct == 2 && loads == 1, "request coalescing");
    megacache::Client writer(options());
    writer.set(v["l1_key"], "external");
    const auto refreshed = client.get_or_load(v["l1_key"], [&] {
        loads++;
        return std::string("unexpected");
    }, policy);
    check(refreshed.value == "external" && loads == 1, "fresh value avoids the loader");
}

}  // namespace

int main() {
    if (!std::getenv("MEGACACHE_CONFORMANCE_HOST") || !std::getenv("MEGACACHE_CONFORMANCE_PORT")
        || !std::getenv("MEGACACHE_FIXTURES")) {
        std::cerr << "run this through conformance/run.py --sdk cpp\n";
        return 2;
    }
    try {
        run();
    } catch (const std::exception& error) {
        std::cerr << "C++ SDK conformance failed: " << error.what() << "\n";
        return 1;
    }
    std::cout << "C++ SDK conformance passed\n";
    return 0;
}
