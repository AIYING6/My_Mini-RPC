#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "mmrpc/base/status.h"
#include "mmrpc/net/event_loop_thread.h"
#include "mmrpc/rpc/connection_pool.h"
#include "mmrpc/rpc/service_discovery.h"

namespace {

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

}  // namespace

int main(int argc, char* argv[]) {
    try {
        const std::filesystem::path config_path =
            argc >= 2 ? argv[1] : "config/services.json";

        mmrpc::rpc::JsonServiceDiscovery discovery(config_path);
        const auto load_status = discovery.loadOnce();
        require(load_status.ok(), load_status.toString());
        const auto snapshot = discovery.snapshot();
        require(snapshot != nullptr, "service discovery snapshot is null");
        const auto* endpoints = snapshot->find("DemoService");
        require(endpoints != nullptr && !endpoints->empty(),
                "DemoService has no endpoint");

        mmrpc::net::EventLoopThread io_thread({}, "rpc-pool-client-io");
        auto* io_loop = io_thread.startLoop();
        auto pool_result = mmrpc::rpc::RpcConnectionPool::create(
            io_loop, endpoints->front(), "DemoServicePool");
        require(pool_result.ok(), pool_result.status().toString());
        auto pool = std::move(pool_result).value();
        require(pool->start().ok(), "connection pool failed to start");
        require(pool->waitUntilReady(),
                "pool minimum connections were not ready within 2 s");

        auto echo = pool->call("DemoService", "Echo", "pool-ready",
                               std::chrono::seconds(1));
        require(echo.ok(), "pool Echo failed: " + echo.status().toString());
        require(echo.value().payload == "echo:pool-ready", "Echo returned the wrong payload");
        std::cout << "pool call succeeded: " << echo.value().payload << '\n';

        constexpr int kParallelSlowCalls = 3;

        // 第一波并发只负责触发 max_connections=3 的扩容。连接建立是异步的，
        // 不把“第三条 TCP 连接必须在前两次 150ms SlowEcho 返回前就完成”当成功条件，
        // 否则测试会把调度时机误当成连接池功能语义。
        std::atomic_int warmup_success_count{0};
        std::barrier warmup_gate(kParallelSlowCalls + 1);
        std::vector<std::thread> warmup_callers;
        warmup_callers.reserve(kParallelSlowCalls);
        for (int index = 0; index < kParallelSlowCalls; ++index) {
            warmup_callers.emplace_back([pool, index, &warmup_success_count,
                                         &warmup_gate] {
                warmup_gate.arrive_and_wait();
                auto response = pool->call(
                    "DemoService", "SlowEcho", "warmup-" + std::to_string(index),
                    std::chrono::seconds(2));
                if (response.ok() && response.value().payload ==
                                         "slow:warmup-" + std::to_string(index)) {
                    warmup_success_count.fetch_add(1);
                }
            });
        }
        warmup_gate.arrive_and_wait();
        for (auto& caller : warmup_callers) {
            caller.join();
        }
        require(warmup_success_count.load() == kParallelSlowCalls,
                "not all SlowEcho calls succeeded while triggering scale-up");

        bool three_connections_ready = false;
        for (int attempt = 0; attempt < 100; ++attempt) {
            const auto current = pool->stats();
            if (current.connection_count == 3U && current.connected_count == 3U) {
                three_connections_ready = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        require(three_connections_ready,
                "third connection was not ready within the wait window after scale-up");

        // 第二波在三条连接都 Ready 之后同时起跑，专门验证 Least-In-Flight 能把
        // 三个并发请求各分配到一个空闲连接。这样把“扩容建立连接”和“负载分配”
        // 两个机制拆开验证，避免依赖机器调度速度。
        std::atomic_int success_count{0};
        std::barrier load_gate(kParallelSlowCalls + 1);
        std::vector<std::thread> callers;
        callers.reserve(kParallelSlowCalls);
        for (int index = 0; index < kParallelSlowCalls; ++index) {
            callers.emplace_back([pool, index, &success_count, &load_gate] {
                load_gate.arrive_and_wait();
                auto response = pool->call(
                    "DemoService", "SlowEcho", "slow-" + std::to_string(index),
                    std::chrono::seconds(2));
                if (response.ok() &&
                    response.value().payload == "slow:slow-" + std::to_string(index)) {
                    success_count.fetch_add(1);
                }
            });
        }
        load_gate.arrive_and_wait();

        bool saw_three_busy_connections = false;
        for (int attempt = 0; attempt < 100; ++attempt) {
            const auto current = pool->stats();
            if (current.connection_count == 3U && current.connected_count == 3U &&
                current.total_in_flight == 3U) {
                saw_three_busy_connections = true;
                std::cout << "least-in-flight spread over three connections: ";
                for (const auto& slot : current.slots) {
                    std::cout << "conn" << slot.index << '=' << slot.in_flight << ' ';
                }
                std::cout << '\n';
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        for (auto& caller : callers) {
            caller.join();
        }
        require(success_count.load() == kParallelSlowCalls,
                "not all concurrent SlowEcho calls succeeded");
        require(saw_three_busy_connections,
                "after three connections were ready, each did not carry one in-flight request");

        // 单连接、单 In-flight、一个等待位置：第三个请求必须被快速拒绝。
        auto bounded_endpoint = endpoints->front();
        bounded_endpoint.id = "bounded-demo";
        bounded_endpoint.min_connections = 1;
        bounded_endpoint.max_connections = 1;
        bounded_endpoint.max_inflight_per_connection = 1;
        bounded_endpoint.max_waiting_requests = 1;
        auto bounded_result = mmrpc::rpc::RpcConnectionPool::create(
            io_loop, bounded_endpoint, "BoundedPool");
        require(bounded_result.ok(), bounded_result.status().toString());
        auto bounded_pool = std::move(bounded_result).value();
        require(bounded_pool->start().ok(), "bounded pool failed to start");
        require(bounded_pool->waitUntilReady(),
                "bounded pool not ready");

        std::thread first([bounded_pool] {
            (void)bounded_pool->call("DemoService", "SlowEcho", "first",
                                     std::chrono::seconds(2));
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        std::thread second([bounded_pool] {
            (void)bounded_pool->call("DemoService", "SlowEcho", "second",
                                     std::chrono::seconds(2));
        });

        bool waiter_registered = false;
        for (int attempt = 0; attempt < 30; ++attempt) {
            if (bounded_pool->stats().waiting_requests == 1U) {
                waiter_registered = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        require(waiter_registered, "second request did not enter the bounded wait queue");

        auto overflow = bounded_pool->call("DemoService", "Echo", "overflow",
                                           std::chrono::seconds(1));
        require(!overflow.ok(), "third request must not succeed when the wait queue is full");
        require(overflow.status().code() ==
                    mmrpc::base::StatusCode::kResourceExhausted,
                "full wait queue should return RESOURCE_EXHAUSTED");
        std::cout << "bounded wait queue rejected: " << overflow.status().toString() << '\n';

        first.join();
        second.join();
        bounded_pool->stop();
        bounded_pool.reset();
        pool->stop();
        pool.reset();

        std::cout << "My_Mini_RPC pool + service-discovery integration demo succeeded." << std::endl;
        return EXIT_SUCCESS;
    } catch (const std::exception& exception) {
        std::cerr << "pool client failed: " << exception.what() << '\n';
        return EXIT_FAILURE;
    }
}
