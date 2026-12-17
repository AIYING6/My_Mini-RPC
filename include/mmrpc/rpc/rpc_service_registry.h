#pragma once

#include <cstdint>
#include <chrono>
#include <functional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>

#include "mmrpc/base/cancellation.h"
#include "mmrpc/base/result.h"
#include "mmrpc/rpc/rpc_metadata.h"

namespace mmrpc::rpc {

struct RpcRequestContext {
    std::uint64_t request_id{0};
    RequestMeta metadata;
    std::string peer_address;
    base::CancellationToken cancellation_token;
    std::chrono::steady_clock::time_point deadline{};

    [[nodiscard]] bool isCancellationRequested() const noexcept {
        return cancellation_token.isCancellationRequested();
    }

    [[nodiscard]] bool deadlineExceeded() const noexcept {
        return deadline != std::chrono::steady_clock::time_point{} &&
               std::chrono::steady_clock::now() >= deadline;
    }
};

/**
 * @brief 保存 service/method 到业务处理函数的映射。
 *
 * Handler 输入原始 payload 与请求上下文，输出响应 payload 或 Status。
 * 注册一般发生在服务器启动前；shared_mutex 使多个 IO 线程可并发查询。
 */
class RpcServiceRegistry {
  public:
    using MethodHandler =
        std::function<base::Result<std::string>(std::string_view, const RpcRequestContext&)>;

    [[nodiscard]] base::Status registerMethod(std::string service, std::string method,
                                              MethodHandler handler);
    [[nodiscard]] base::Result<std::string> invoke(std::string_view service,
                                                   std::string_view method,
                                                   std::string_view payload,
                                                   const RpcRequestContext& context) const;
    [[nodiscard]] bool contains(std::string_view service, std::string_view method) const;
    [[nodiscard]] std::size_t methodCount() const;

  private:
    [[nodiscard]] static std::string makeKey(std::string_view service, std::string_view method);

    mutable std::shared_mutex mutex_;
    std::unordered_map<std::string, MethodHandler> handlers_;
};

}  // namespace mmrpc::rpc
