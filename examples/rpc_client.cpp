#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "mmrpc/base/status.h"
#include "mmrpc/net/event_loop_thread.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/rpc/rpc_channel.h"

namespace {

std::uint16_t parsePort(int argc, char* argv[]) {
    if (argc < 3) {
        return 18892;
    }
    const int port = std::stoi(argv[2]);
    if (port <= 0 || port > 65535) {
        throw std::invalid_argument("port must be between 1 and 65535");
    }
    return static_cast<std::uint16_t>(port);
}

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

}  // namespace

int main(int argc, char* argv[]) {
    try {
        const std::string ip = argc >= 2 ? argv[1] : "127.0.0.1";
        const std::uint16_t port = parsePort(argc, argv);

        mmrpc::net::EventLoopThread io_thread({}, "rpc-client-io");
        mmrpc::net::EventLoop* io_loop = io_thread.startLoop();
        auto channel = mmrpc::rpc::RpcChannel::create(
            io_loop, mmrpc::net::InetAddress(ip, port), "ExampleRpcChannel");
        channel->connect();
        require(channel->waitUntilConnected(std::chrono::seconds(2)),
                "timed out waiting for the server connection");

        mmrpc::rpc::RpcCallOptions options;
        options.trace_id = "demo-trace-001";
        options.idempotent = true;
        options.caller = "mmrpc_rpc_client";

        auto echo = channel->call("DemoService", "Echo", "hello-rpc",
                                  std::chrono::seconds(1), options);
        require(echo.ok(), "Echo call failed: " + echo.status().toString());
        require(echo.value().payload == "echo:hello-rpc", "Echo returned the wrong payload");
        std::cout << "Echo response: " << echo.value().payload
                  << ", server elapsed " << echo.value().metadata.server_elapsed_us << " us\n";

        auto add = channel->call("MathService", "Add", "7,35", std::chrono::seconds(1));
        require(add.ok(), "Add call failed: " + add.status().toString());
        require(add.value().payload == "42", "Add did not return 42");
        std::cout << "Add response: 7 + 35 = " << add.value().payload << '\n';

        auto missing = channel->call("DemoService", "Missing", "",
                                      std::chrono::seconds(1));
        require(!missing.ok(), "call to a missing method must not succeed");
        require(missing.status().code() == mmrpc::base::StatusCode::kNotFound,
                "missing method should return NOT_FOUND");
        std::cout << "missing method returned: " << missing.status().toString() << '\n';

        auto slow = channel->call("DemoService", "SlowEcho", "late",
                                   std::chrono::milliseconds(30));
        require(!slow.ok(), "SlowEcho should time out");
        require(slow.status().code() == mmrpc::base::StatusCode::kDeadlineExceeded,
                "SlowEcho should return DEADLINE_EXCEEDED");
        std::cout << "timed-out call returned: " << slow.status().toString() << '\n';

        // 等待迟到响应抵达，验证它不会错误完成后续请求。
        std::this_thread::sleep_for(std::chrono::milliseconds(180));
        auto after_timeout = channel->call("DemoService", "Echo", "after-timeout",
                                           std::chrono::seconds(1));
        require(after_timeout.ok(), "call after a timeout failed");
        require(after_timeout.value().payload == "echo:after-timeout",
                "late response polluted the next call");

        constexpr int kConcurrentCalls = 20;
        std::atomic_int successful_calls{0};
        std::vector<std::thread> workers;
        workers.reserve(kConcurrentCalls);
        for (int index = 0; index < kConcurrentCalls; ++index) {
            workers.emplace_back([channel, index, &successful_calls] {
                const std::string payload = "parallel-" + std::to_string(index);
                auto response = channel->call("DemoService", "Echo", payload,
                                              std::chrono::seconds(2));
                if (response.ok() && response.value().payload == "echo:" + payload) {
                    successful_calls.fetch_add(1);
                }
            });
        }
        for (auto& worker : workers) {
            worker.join();
        }
        require(successful_calls.load() == kConcurrentCalls,
                "concurrent RPC response mismatch");
        require(channel->pendingCallCount() == 0U, "PendingCallTable should be empty after the calls");
        std::cout << "concurrent calls succeeded: " << successful_calls.load() << '/' << kConcurrentCalls
                  << '\n';

        channel->disconnect();
        require(channel->waitUntilDisconnected(std::chrono::seconds(2)),
                "timed out waiting for the RPC connection to close");
        channel.reset();

        std::cout << "My_Mini_RPC method-call integration demo succeeded." << std::endl;
        return EXIT_SUCCESS;
    } catch (const std::exception& exception) {
        std::cerr << "My_Mini_RPC client failed: " << exception.what() << '\n';
        return EXIT_FAILURE;
    }
}
