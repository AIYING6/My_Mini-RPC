#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

#include "mmrpc/base/result.h"
#include "mmrpc/base/status.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/rpc/rpc_server.h"

namespace {

mmrpc::net::EventLoop* global_loop = nullptr;

void signalHandler(int) {
    if (global_loop != nullptr) {
        global_loop->quit();
    }
}

std::uint16_t parsePort(int argc, char* argv[]) {
    if (argc < 2) {
        return 18894;
    }
    const int port = std::stoi(argv[1]);
    if (port <= 0 || port > 65535) {
        throw std::invalid_argument("port must be between 1 and 65535");
    }
    return static_cast<std::uint16_t>(port);
}

}  // namespace

int main(int argc, char* argv[]) {
    try {
        const std::uint16_t port = parsePort(argc, argv);
        mmrpc::net::EventLoop loop;
        global_loop = &loop;
        std::signal(SIGINT, signalHandler);
        std::signal(SIGTERM, signalHandler);

        mmrpc::rpc::RpcServer server(&loop, mmrpc::net::InetAddress(port),
                                      "MmrpcAsyncRpcExample");
        server.setThreadCount(2);
        server.setWorkerThreadCount(2);
        server.setWorkerQueueCapacity(64);

        auto status = server.registerMethod(
            "AsyncService", "Echo",
            [](std::string_view payload, const mmrpc::rpc::RpcRequestContext&)
                -> mmrpc::base::Result<std::string> {
                return "async:" + std::string(payload);
            });
        if (!status.ok()) {
            throw std::runtime_error(status.toString());
        }

        status = server.registerMethod(
            "AsyncService", "CooperativeSlow",
            [](std::string_view payload, const mmrpc::rpc::RpcRequestContext& context)
                -> mmrpc::base::Result<std::string> {
                for (int step = 0; step < 200; ++step) {
                    if (context.isCancellationRequested() || context.deadlineExceeded()) {
                        std::cout << "server handler observed cancel for request_id="
                                  << context.request_id << std::endl;
                        return mmrpc::base::Status(
                            mmrpc::base::StatusCode::kCancelled,
                            "CooperativeSlow stopped at a cancellation checkpoint");
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
                return "slow:" + std::string(payload);
            });
        if (!status.ok()) {
            throw std::runtime_error(status.toString());
        }

        server.start();
        std::cout << "My_Mini_RPC async/coroutine example server started, listening on port " << port
                  << std::endl;
        loop.loop();
        global_loop = nullptr;
        return EXIT_SUCCESS;
    } catch (const std::exception& exception) {
        std::cerr << "async RPC example server failed to start: " << exception.what() << '\n';
        return EXIT_FAILURE;
    }
}
