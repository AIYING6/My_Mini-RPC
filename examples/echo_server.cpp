#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>

#include "mmrpc/net/buffer.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/net/tcp_connection.h"
#include "mmrpc/net/tcp_server.h"

namespace {

mmrpc::net::EventLoop* global_loop = nullptr;

void signalHandler(int) {
    if (global_loop != nullptr) {
        global_loop->quit();
    }
}

std::uint16_t parsePort(int argc, char* argv[]) {
    if (argc < 2) {
        return 18888;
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

        mmrpc::net::InetAddress listen_address(port);
        mmrpc::net::TcpServer server(&loop, listen_address, "MmrpcEcho");
        server.setThreadCount(2);

        server.setConnectionCallback([](const mmrpc::net::TcpConnectionPtr& connection) {
            std::cout << (connection->connected() ? "connection established: " : "connection closed: ")
                      << connection->peerAddress().toIpPort() << std::endl;
        });

        server.setMessageCallback(
            [](const mmrpc::net::TcpConnectionPtr& connection, mmrpc::net::Buffer* buffer,
               mmrpc::net::Timestamp) {
                const std::string message = buffer->retrieveAllAsString();
                std::cout << "message received: " << message << std::endl;
                connection->send(message);
            });

        server.start();
        std::cout << "echo server started, listening on port " << port << std::endl;
        std::cout << "Press Ctrl+C to stop." << std::endl;
        loop.loop();
        global_loop = nullptr;
        std::cout << "echo server stopped." << std::endl;
        return EXIT_SUCCESS;
    } catch (const std::exception& exception) {
        std::cerr << "echo server failed to start: " << exception.what() << std::endl;
        return EXIT_FAILURE;
    }
}
