#include <algorithm>
#include <chrono>
#include <cctype>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

#include "mmrpc/base/result.h"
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
        return 18892;
    }
    const int port = std::stoi(argv[1]);
    if (port <= 0 || port > 65535) {
        throw std::invalid_argument("port must be between 1 and 65535");
    }
    return static_cast<std::uint16_t>(port);
}

mmrpc::base::Result<std::string> add(std::string_view payload) {
    const auto comma = payload.find(',');
    if (comma == std::string_view::npos) {
        return mmrpc::base::Status(mmrpc::base::StatusCode::kInvalidArgument,
                                    "Add payload must be a,b, for example 7,35");
    }
    try {
        const long long left = std::stoll(std::string(payload.substr(0, comma)));
        const long long right = std::stoll(std::string(payload.substr(comma + 1U)));
        return std::to_string(left + right);
    } catch (const std::exception&) {
        return mmrpc::base::Status(mmrpc::base::StatusCode::kInvalidArgument,
                                    "Add payload contains an invalid integer");
    }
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
                                      "MmrpcRpcExample");
        server.setThreadCount(2);

        auto status = server.registerMethod(
            "DemoService", "Echo",
            [](std::string_view payload, const mmrpc::rpc::RpcRequestContext& context)
                -> mmrpc::base::Result<std::string> {
                std::cout << "Echo request_id=" << context.request_id
                          << " caller=" << context.metadata.caller
                          << " peer=" << context.peer_address << '\n';
                return "echo:" + std::string(payload);
            });
        if (!status.ok()) {
            throw std::runtime_error(status.toString());
        }

        status = server.registerMethod(
            "DemoService", "Upper",
            [](std::string_view payload, const mmrpc::rpc::RpcRequestContext&)
                -> mmrpc::base::Result<std::string> {
                std::string output(payload);
                std::transform(output.begin(), output.end(), output.begin(), [](unsigned char ch) {
                    return static_cast<char>(std::toupper(ch));
                });
                return output;
            });
        if (!status.ok()) {
            throw std::runtime_error(status.toString());
        }

        status = server.registerMethod(
            "MathService", "Add",
            [](std::string_view payload, const mmrpc::rpc::RpcRequestContext&)
                -> mmrpc::base::Result<std::string> { return add(payload); });
        if (!status.ok()) {
            throw std::runtime_error(status.toString());
        }

        status = server.registerMethod(
            "DemoService", "SlowEcho",
            [](std::string_view payload, const mmrpc::rpc::RpcRequestContext&)
                -> mmrpc::base::Result<std::string> {
                std::this_thread::sleep_for(std::chrono::milliseconds(150));
                return "slow:" + std::string(payload);
            });
        if (!status.ok()) {
            throw std::runtime_error(status.toString());
        }

        server.start();
        std::cout << "My_Mini_RPC example server started, listening on port " << port
                  << ", registered " << server.methodCount() << " methods." << std::endl;
        std::cout << "Press Ctrl+C to stop." << std::endl;
        loop.loop();
        global_loop = nullptr;
        return EXIT_SUCCESS;
    } catch (const std::exception& exception) {
        std::cerr << "My_Mini_RPC example server failed to start: " << exception.what() << '\n';
        return EXIT_FAILURE;
    }
}
