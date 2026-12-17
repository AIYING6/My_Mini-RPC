#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>

namespace mmrpc::rpc {

/**
 * @brief 一个可连接的 RPC 服务实例及其连接池参数。
 *
 * V1 只接受 IPv4 字面量，避免把 DNS、服务发现和连接建立混成一个隐式过程。
 */
struct Endpoint {
    std::string id;
    std::string host{"127.0.0.1"};
    std::uint16_t port{0};

    std::size_t min_connections{1};
    std::size_t max_connections{4};
    std::size_t max_inflight_per_connection{64};
    std::size_t max_waiting_requests{1024};

    std::chrono::milliseconds connect_timeout{1000};
    std::chrono::milliseconds retry_initial_delay{100};
    std::chrono::milliseconds retry_maximum_delay{5000};

    // 连接池健康剔除阈值：单个槽位连续达到该次数的传输层失败后，
    // 在途调用清零时会被剔除并补建一条全新连接。必须 >= 1。
    std::size_t max_slot_failures{3};

    [[nodiscard]] std::string address() const {
        return host + ":" + std::to_string(port);
    }
};

}  // namespace mmrpc::rpc
