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
#include "mmrpc/rpc/rpc_codec.h"
#include "mmrpc/rpc/wire_protocol.h"

namespace {

mmrpc::net::EventLoop* global_loop = nullptr;

void signalHandler(int) {
    if (global_loop != nullptr) {
        global_loop->quit();
    }
}

std::uint16_t parsePort(int argc, char* argv[]) {
    if (argc < 2) {
        return 18890;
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
        mmrpc::net::TcpServer server(&loop, listen_address, "MmrpcRpcFrameEcho");
        server.setThreadCount(2);

        const auto codec = std::make_shared<mmrpc::rpc::RpcCodec>();
        server.setMessageCallback(
            [codec](const mmrpc::net::TcpConnectionPtr& connection,
                    mmrpc::net::Buffer* buffer, mmrpc::net::Timestamp) {
                while (true) {
                    auto decoded = codec->tryDecode(buffer);
                    if (!decoded.ok()) {
                        std::cerr << "protocol error, closing connection: " << decoded.status().toString() << '\n';
                        connection->forceClose();
                        return;
                    }
                    if (decoded.value().state == mmrpc::rpc::DecodeState::kNeedMoreData) {
                        return;
                    }

                    const auto& request = *decoded.value().frame;
                    if (request.frame_type != mmrpc::rpc::FrameType::kRequest) {
                        std::cerr << "this demo accepts REQUEST frames only, got: "
                                  << mmrpc::rpc::frameTypeName(request.frame_type) << '\n';
                        connection->forceClose();
                        return;
                    }

                    mmrpc::rpc::RpcFrame response;
                    response.frame_type = mmrpc::rpc::FrameType::kResponse;
                    response.request_id = request.request_id;
                    response.metadata = request.metadata;
                    response.payload = "echo:" + request.payload;

                    auto encoded = codec->encode(response);
                    if (!encoded.ok()) {
                        std::cerr << "response encode failed: " << encoded.status().toString() << '\n';
                        connection->forceClose();
                        return;
                    }
                    connection->send(encoded.value());
                }
            });

        server.start();
        std::cout << "RPC frame echo server started, listening on port " << port << std::endl;
        std::cout << "Press Ctrl+C to stop." << std::endl;
        loop.loop();
        global_loop = nullptr;
        return EXIT_SUCCESS;
    } catch (const std::exception& exception) {
        std::cerr << "RPC frame echo server failed to start: " << exception.what() << '\n';
        return EXIT_FAILURE;
    }
}
