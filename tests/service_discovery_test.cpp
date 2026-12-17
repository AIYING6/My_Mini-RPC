#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>

#include "mmrpc/base/status.h"
#include "mmrpc/rpc/service_discovery.h"
#include "test_support.h"

namespace {

void writeFile(const std::filesystem::path& path, const std::string& content) {
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output << content;
    output.flush();
}

std::string config(std::uint64_t version, std::uint16_t port) {
    return "{\n"
           "  \"version\": " + std::to_string(version) + ",\n"
           "  \"services\": [\n"
           "    {\n"
           "      \"name\": \"DemoService\",\n"
           "      \"endpoints\": [\n"
           "        {\n"
           "          \"id\": \"demo-a\",\n"
           "          \"host\": \"127.0.0.1\",\n"
           "          \"port\": " + std::to_string(port) + ",\n"
           "          \"min_connections\": 2,\n"
           "          \"max_connections\": 3,\n"
           "          \"max_inflight_per_connection\": 1,\n"
           "          \"max_waiting_requests\": 4,\n"
           "          \"connect_timeout_ms\": 1000,\n"
           "          \"retry_initial_delay_ms\": 50,\n"
           "          \"retry_maximum_delay_ms\": 500,\n"
           "          \"max_slot_failures\": 5\n"
           "        }\n"
           "      ]\n"
           "    }\n"
           "  ]\n"
           "}\n";
}

}  // namespace

int main() {
    const auto path = std::filesystem::temp_directory_path() /
                      ("mmrpc_service_discovery_" +
                       std::to_string(std::chrono::steady_clock::now()
                                          .time_since_epoch()
                                          .count()) +
                       ".json");

    writeFile(path, config(1, 18896));
    mmrpc::rpc::JsonServiceDiscovery discovery(path, std::chrono::milliseconds(50));
    MMRPC_CHECK(discovery.loadOnce().ok());

    auto first = discovery.snapshot();
    MMRPC_CHECK(first != nullptr);
    MMRPC_CHECK(first->version == 1U);
    const auto* endpoints = first->find("DemoService");
    MMRPC_CHECK(endpoints != nullptr);
    MMRPC_CHECK(endpoints->size() == 1U);
    MMRPC_CHECK((*endpoints)[0].port == 18896U);
    MMRPC_CHECK((*endpoints)[0].min_connections == 2U);
    MMRPC_CHECK((*endpoints)[0].max_slot_failures == 5U);

    // 非法更新必须保留旧 Snapshot。
    writeFile(path,
              R"({"version":2,"services":[{"name":"DemoService","endpoints":[{"id":"bad","host":"not-an-ip","port":18897}]}]})");
    const auto invalid = discovery.loadOnce();
    MMRPC_CHECK(!invalid.ok());
    MMRPC_CHECK(invalid.code() == mmrpc::base::StatusCode::kInvalidArgument);
    MMRPC_CHECK(discovery.snapshot() == first);

    discovery.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(80));
    writeFile(path, config(3, 18898));

    bool reloaded = false;
    for (int attempt = 0; attempt < 40; ++attempt) {
        auto current = discovery.snapshot();
        if (current && current->version == 3U) {
            const auto* current_endpoints = current->find("DemoService");
            reloaded = current_endpoints != nullptr &&
                       (*current_endpoints)[0].port == 18898U;
            if (reloaded) {
                break;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    discovery.stop();
    MMRPC_CHECK(reloaded);
    MMRPC_CHECK(discovery.lastStatus().ok());

    std::error_code error;
    std::filesystem::remove(path, error);
    return EXIT_SUCCESS;
}
