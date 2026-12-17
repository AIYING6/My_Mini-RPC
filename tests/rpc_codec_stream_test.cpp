#include <cstddef>
#include <cstdlib>
#include <string>
#include <vector>

#include "mmrpc/net/buffer.h"
#include "mmrpc/rpc/rpc_codec.h"
#include "test_support.h"

namespace {

mmrpc::rpc::RpcFrame makeFrame(std::uint64_t request_id, std::string payload) {
    mmrpc::rpc::RpcFrame frame;
    frame.frame_type = mmrpc::rpc::FrameType::kRequest;
    frame.request_id = request_id;
    frame.metadata = "service=Demo;method=Echo";
    frame.payload = std::move(payload);
    return frame;
}

}  // namespace

int main() {
    using mmrpc::rpc::DecodeState;
    mmrpc::rpc::RpcCodec codec;

    const auto first_encoded_result = codec.encode(makeFrame(1, "first"));
    const auto second_encoded_result = codec.encode(makeFrame(2, "second"));
    MMRPC_CHECK(first_encoded_result.ok());
    MMRPC_CHECK(second_encoded_result.ok());

    const std::string first_encoded = first_encoded_result.value();
    mmrpc::net::Buffer fragmented;

    for (std::size_t index = 0; index + 1 < first_encoded.size(); ++index) {
        fragmented.append(first_encoded.data() + index, 1);
        const std::size_t before = fragmented.readableBytes();
        auto result = codec.tryDecode(&fragmented);
        MMRPC_CHECK(result.ok());
        MMRPC_CHECK(result.value().state == DecodeState::kNeedMoreData);
        MMRPC_CHECK(fragmented.readableBytes() == before);
    }

    fragmented.append(first_encoded.data() + first_encoded.size() - 1, 1);
    auto completed = codec.tryDecode(&fragmented);
    MMRPC_CHECK(completed.ok());
    MMRPC_CHECK(completed.value().state == DecodeState::kFrameReady);
    MMRPC_CHECK(completed.value().frame->request_id == 1);
    MMRPC_CHECK(completed.value().frame->payload == "first");
    MMRPC_CHECK(fragmented.readableBytes() == 0);

    mmrpc::net::Buffer sticky;
    sticky.append(first_encoded_result.value());
    sticky.append(second_encoded_result.value());

    auto first = codec.tryDecode(&sticky);
    MMRPC_CHECK(first.ok());
    MMRPC_CHECK(first.value().state == DecodeState::kFrameReady);
    MMRPC_CHECK(first.value().frame->request_id == 1);
    MMRPC_CHECK(sticky.readableBytes() == second_encoded_result.value().size());

    auto second = codec.tryDecode(&sticky);
    MMRPC_CHECK(second.ok());
    MMRPC_CHECK(second.value().state == DecodeState::kFrameReady);
    MMRPC_CHECK(second.value().frame->request_id == 2);
    MMRPC_CHECK(second.value().frame->payload == "second");
    MMRPC_CHECK(sticky.readableBytes() == 0);

    std::vector<mmrpc::rpc::RpcFrame> frames;
    for (std::uint64_t request_id = 10; request_id < 110; ++request_id) {
        frames.push_back(makeFrame(request_id, "stream-" + std::to_string(request_id)));
    }

    std::string byte_stream;
    for (const auto& frame : frames) {
        auto encoded = codec.encode(frame);
        MMRPC_CHECK(encoded.ok());
        byte_stream += encoded.value();
    }

    mmrpc::net::Buffer random_chunks;
    std::size_t offset = 0;
    std::size_t decoded_count = 0;
    while (offset < byte_stream.size()) {
        const std::size_t chunk_size = std::min<std::size_t>((offset % 17U) + 1U,
                                                             byte_stream.size() - offset);
        random_chunks.append(byte_stream.data() + offset, chunk_size);
        offset += chunk_size;

        while (true) {
            auto result = codec.tryDecode(&random_chunks);
            MMRPC_CHECK(result.ok());
            if (result.value().state == DecodeState::kNeedMoreData) {
                break;
            }
            MMRPC_CHECK(result.value().frame->request_id == frames[decoded_count].request_id);
            MMRPC_CHECK(result.value().frame->payload == frames[decoded_count].payload);
            ++decoded_count;
        }
    }

    MMRPC_CHECK(decoded_count == frames.size());
    MMRPC_CHECK(random_chunks.readableBytes() == 0);
    return EXIT_SUCCESS;
}
