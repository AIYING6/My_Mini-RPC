#include <cstdlib>
#include <iostream>
#include <string>

#include "mmrpc/net/buffer.h"
#include "mmrpc/rpc/rpc_codec.h"
#include "mmrpc/rpc/wire_protocol.h"

int main() {
    mmrpc::rpc::RpcCodec codec;

    mmrpc::rpc::RpcFrame request;
    request.frame_type = mmrpc::rpc::FrameType::kRequest;
    request.request_id = 42;
    request.metadata = "service=DemoService;method=Echo";
    request.payload = "hello-rpc-codec";

    auto encoded = codec.encode(request);
    if (!encoded.ok()) {
        std::cerr << "encode failed: " << encoded.status().toString() << '\n';
        return EXIT_FAILURE;
    }

    std::cout << "encoded successfully, total bytes: " << encoded.value().size() << '\n';
    std::cout << "The first 32 bytes are the fixed header, followed by metadata and payload.\n";

    mmrpc::net::Buffer input;
    const std::size_t split = encoded.value().size() / 2;
    input.append(encoded.value().data(), split);

    auto first_try = codec.tryDecode(&input);
    if (!first_try.ok()) {
        std::cerr << "first decode hit a protocol error: " << first_try.status().toString() << '\n';
        return EXIT_FAILURE;
    }
    if (first_try.value().state == mmrpc::rpc::DecodeState::kNeedMoreData) {
        std::cout << "Only the first half arrived: not enough data, the codec keeps the buffer and waits for the rest.\n";
    }

    input.append(encoded.value().data() + split, encoded.value().size() - split);
    auto second_try = codec.tryDecode(&input);
    if (!second_try.ok() || !second_try.value().frame.has_value()) {
        std::cerr << "full-frame decode failed\n";
        return EXIT_FAILURE;
    }

    const auto& frame = *second_try.value().frame;
    std::cout << "full frame decoded://n"
              << "  type       = " << mmrpc::rpc::frameTypeName(frame.frame_type) << '\n'
              << "  request_id = " << frame.request_id << '\n'
              << "  metadata   = " << frame.metadata << '\n'
              << "  payload    = " << frame.payload << '\n';
    return EXIT_SUCCESS;
}
