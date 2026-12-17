#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <vector>

#include "mmrpc/base/result.h"
#include "mmrpc/net/timer.h"
#include "mmrpc/rpc/rpc_metadata.h"

namespace mmrpc::rpc {

struct RpcResponse {
    ResponseMeta metadata;
    std::string payload;
};

using RpcCallback = std::function<void(base::Result<RpcResponse>)>;

/**
 * @brief 保存一条已经发出、尚未完成的 RPC 调用。
 *
 * tryComplete() 是响应、超时、取消和断连的统一终态入口。
 * 第一个进入终态的路径保存结果并触发回调；后续路径会得到 false。
 */
class PendingCall {
  public:
    explicit PendingCall(std::uint64_t request_id, RpcCallback callback = {})
        : request_id_(request_id), callback_(std::move(callback)) {}

    [[nodiscard]] std::uint64_t requestId() const noexcept { return request_id_; }
    [[nodiscard]] bool tryComplete(base::Result<RpcResponse> result);
    void wait();
    [[nodiscard]] bool waitUntil(std::chrono::steady_clock::time_point deadline);
    [[nodiscard]] base::Result<RpcResponse> result() const;
    [[nodiscard]] bool completed() const;

    void setTimerId(net::TimerId timer_id);
    [[nodiscard]] net::TimerId takeTimerId();

  private:
    std::uint64_t request_id_;
    mutable std::mutex mutex_;
    std::condition_variable condition_;
    std::optional<base::Result<RpcResponse>> result_;
    RpcCallback callback_;
    net::TimerId timer_id_;
};

class PendingCallTable {
  public:
    [[nodiscard]] base::Status insert(const std::shared_ptr<PendingCall>& call);
    [[nodiscard]] std::shared_ptr<PendingCall> find(std::uint64_t request_id) const;
    [[nodiscard]] std::shared_ptr<PendingCall> take(std::uint64_t request_id);
    [[nodiscard]] bool eraseIfSame(std::uint64_t request_id,
                                   const std::shared_ptr<PendingCall>& expected);
    [[nodiscard]] std::vector<std::shared_ptr<PendingCall>> takeAll();
    void failAll(const base::Status& status);
    [[nodiscard]] std::size_t size() const;

  private:
    mutable std::mutex mutex_;
    std::unordered_map<std::uint64_t, std::shared_ptr<PendingCall>> calls_;
};

}  // namespace mmrpc::rpc
