#include <cstddef>
#include <cstdint>
#include <string_view>

#include "mmrpc/net/buffer.h"
#include "mmrpc/rpc/rpc_codec.h"

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size > (1U << 20U)) {
        return 0;
    }
    mmrpc::net::Buffer buffer(size + 1U);
    buffer.append(std::string_view(reinterpret_cast<const char*>(data), size));
    mmrpc::rpc::RpcCodec codec;
    (void)codec.tryDecode(&buffer);
    return 0;
}
