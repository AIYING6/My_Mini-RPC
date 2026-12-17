#pragma once

#include <cstdint>
#include <string>

#include "mmrpc/base/status.h"

namespace mmrpc::rpc {

/**
 * @brief 定义 RPC 请求和响应 metadata 在 C++ 内存中的含义。
 *
 * Wire 兼容：
 *   字段编号与 proto/rpc_metadata.proto 完全一致，编码遵循 Protocol Buffers proto3 Wire Format。
 *   仓库自带自包含的轻量编解码器，不引入 protobuf 运行时；字段编号和编码方式
 *   与 protoc 生成的类型兼容，网络数据保持不变。
 */
struct RequestMeta {
    std::string service;
    std::string method;
    std::uint32_t remaining_timeout_ms{0};
    std::string trace_id;
    bool idempotent{false};
    std::string caller;
};

struct ResponseMeta {
    base::StatusCode status_code{base::StatusCode::kOk};
    std::string error_message;
    std::uint64_t server_elapsed_us{0};
};

}  // namespace mmrpc::rpc
