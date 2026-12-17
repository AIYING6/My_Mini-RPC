#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>

#include "mmrpc/net/event_loop_thread.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/rpc/rpc_channel.h"

namespace {

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

std::uint16_t parsePort(int argc, char* argv[]) {
    if (argc < 3) {
        return 18897;
    }
    const int port = std::stoi(argv[2]);
    if (port <= 0 || port > 65535) {
        throw std::invalid_argument("port must be between 1 and 65535");
    }
    return static_cast<std::uint16_t>(port);
}

}  // namespace

int main(int argc, char* argv[]) {
    try {
        const std::string ip = argc >= 2 ? argv[1] : "127.0.0.1";
        const std::uint16_t port = parsePort(argc, argv);

        mmrpc::net::EventLoopThread io_thread({}, "rpc-reconnect-client-io");
        auto* loop = io_thread.startLoop();
        auto channel = mmrpc::rpc::RpcChannel::create(
            loop, mmrpc::net::InetAddress(ip, port), "ReconnectChannel");
        channel->setReconnectBackoff(std::chrono::milliseconds(50),
                                     std::chrono::milliseconds(400));
        channel->connect();
        require(channel->waitUntilConnected(std::chrono::seconds(5)),
                "initial connection timed out");

        auto first = channel->call("DemoService", "Echo", "before-restart",
                                   std::chrono::seconds(1));
        require(first.ok(), first.status().toString());
        std::cout << "FIRST_CALL_OK" << std::endl;

        require(channel->waitUntilDisconnected(std::chrono::seconds(5)),
                "server-side disconnect was not observed");
        std::cout << "DISCONNECTED_OBSERVED" << std::endl;

        require(channel->waitUntilConnected(std::chrono::seconds(8)),
                "automatic reconnect timed out after the server came back");
        auto second = channel->call("DemoService", "Echo", "after-restart",
                                    std::chrono::seconds(2));
        require(second.ok(), second.status().toString());
        require(second.value().payload == "echo:after-restart",
                "response after reconnect had the wrong payload");
        std::cout << "RECONNECTED_CALL_OK" << std::endl;

        channel->disconnect();
        (void)channel->waitUntilDisconnected(std::chrono::seconds(2));
        channel.reset();
        return EXIT_SUCCESS;
    } catch (const std::exception& exception) {
        std::cerr << "reconnect client failed: " << exception.what() << '\n';
        return EXIT_FAILURE;
    }
}
