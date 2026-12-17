#include <cstdint>
#include <cstdlib>
#include <string>

#include "mmrpc/net/buffer.h"
#include "mmrpc/rpc/rpc_codec.h"
#include "mmrpc/rpc/wire_protocol.h"
#include "test_support.h"

namespace {

mmrpc::rpc::RpcFrame makeRequest() {
    mmrpc::rpc::RpcFrame frame;
    frame.frame_type = mmrpc::rpc::FrameType::kRequest;
    frame.request_id = 0x0102030405060708ULL;
    frame.metadata = std::string("meta\0binary", 11);
    frame.payload = std::string("payload\0bytes", 13);
    return frame;
}

}  // namespace

int main() {
    using mmrpc::rpc::DecodeState;
    using mmrpc::rpc::RpcCodec;

    RpcCodec codec;
    const auto original = makeRequest();
    auto encoded_result = codec.encode(original);
    MMRPC_CHECK(encoded_result.ok());

    const std::string encoded = encoded_result.value();
    MMRPC_CHECK(encoded.size() == mmrpc::rpc::kWireHeaderSize + original.metadata.size() +
                                        original.payload.size());
    MMRPC_CHECK(encoded.substr(0, 4) == "NBRP");
    MMRPC_CHECK(static_cast<unsigned char>(encoded[4]) == 1U);
    MMRPC_CHECK(static_cast<unsigned char>(encoded[5]) == 1U);
    MMRPC_CHECK(static_cast<unsigned char>(encoded[8]) == 0x01U);
    MMRPC_CHECK(static_cast<unsigned char>(encoded[15]) == 0x08U);

    mmrpc::net::Buffer input;
    input.append(encoded);
    auto decoded_result = codec.tryDecode(&input);
    MMRPC_CHECK(decoded_result.ok());
    MMRPC_CHECK(decoded_result.value().state == DecodeState::kFrameReady);
    MMRPC_CHECK(decoded_result.value().frame.has_value());

    const auto& decoded = *decoded_result.value().frame;
    MMRPC_CHECK(decoded.version == original.version);
    MMRPC_CHECK(decoded.frame_type == original.frame_type);
    MMRPC_CHECK(decoded.flags == original.flags);
    MMRPC_CHECK(decoded.request_id == original.request_id);
    MMRPC_CHECK(decoded.metadata == original.metadata);
    MMRPC_CHECK(decoded.payload == original.payload);
    MMRPC_CHECK(input.readableBytes() == 0);

    mmrpc::rpc::RpcFrame ping;
    ping.frame_type = mmrpc::rpc::FrameType::kPing;
    ping.request_id = 0;
    auto ping_encoded = codec.encode(ping);
    MMRPC_CHECK(ping_encoded.ok());

    mmrpc::net::Buffer ping_input;
    ping_input.append(ping_encoded.value());
    auto ping_decoded = codec.tryDecode(&ping_input);
    MMRPC_CHECK(ping_decoded.ok());
    MMRPC_CHECK(ping_decoded.value().frame->frame_type == mmrpc::rpc::FrameType::kPing);
    MMRPC_CHECK(ping_decoded.value().frame->request_id == 0);

    MMRPC_CHECK(mmrpc::rpc::frameTypeName(mmrpc::rpc::FrameType::kResponse) == "RESPONSE");
    return EXIT_SUCCESS;
}
