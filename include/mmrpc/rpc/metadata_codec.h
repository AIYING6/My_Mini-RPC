#pragma once

#include <string>
#include <string_view>

#include "mmrpc/base/result.h"
#include "mmrpc/rpc/rpc_metadata.h"

namespace mmrpc::rpc {

/**
 * @brief RequestMeta / ResponseMeta 的 Protocol Buffers Wire Format 编解码器。
 *
 * 该实现只负责冻结 schema 中使用到的 Varint 和 length-delimited 字段，
 * 同时能够跳过未知字段，便于后续增加可选字段。
 */
class MetadataCodec {
  public:
    [[nodiscard]] static base::Result<std::string> encodeRequest(const RequestMeta& metadata);
    [[nodiscard]] static base::Result<RequestMeta> decodeRequest(std::string_view bytes);

    [[nodiscard]] static base::Result<std::string> encodeResponse(const ResponseMeta& metadata);
    [[nodiscard]] static base::Result<ResponseMeta> decodeResponse(std::string_view bytes);
};

}  // namespace mmrpc::rpc
