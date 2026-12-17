#pragma once

#include <algorithm>
#include <mutex>

#include "mmrpc/base/status.h"

namespace mmrpc::rpc {

/**
 * @brief 客户端重试令牌桶（参考 gRPC retry throttling），防止服务端故障期间
 *   大量幂等调用集中重试形成重试风暴。
 *
 * 语义：
 *   - 初始令牌数 = max_tokens；
 *   - 每次传输层失败花费 1 个令牌（最低 0）；
 *   - 每次成功的 RPC 回复 token_ratio 个令牌（最高 max_tokens）；
 *   - 只有 tokens > max_tokens / 2 时才允许继续重试；低于阈值时调用直接以
 *     最后一次错误终结，但失败仍会继续扣减令牌（直到 0）并靠成功回复恢复。
 *   - 令牌用 double 而不是整数，是因为 token_ratio 可以小于 1（例如 0.1），
 *     这样 10 次成功换 1 次重试额度的策略才能表达；与 gRPC 的实现一致。
 *
 * 与 RpcChannel/RpcConnectionPool 的关系：
 *   RpcChannel 默认不启用（nullptr，重试只受 max_attempts 约束）；可通过
 *   RpcChannel::setRetryThrottling() 给单通道启用，或通过
 *   RpcConnectionPool::setRetryThrottling() 让同一 Endpoint 的所有槽位共享
 *   同一个令牌桶（这样替换槽位后不会得到一桶全新的令牌）。
 */
struct RetryThrottleOptions {
    bool enabled{false};
    // 令牌上限（同时是初始令牌数），取值 [2, 1000]。
    double max_tokens{10.0};
    // 每次成功调用恢复的令牌数，取值 (0, 1]。
    double token_ratio{0.1};
};

[[nodiscard]] inline base::Status validateRetryThrottleOptions(
    const RetryThrottleOptions& options) {
    if (!options.enabled) {
        return base::Status::okStatus();
    }
    if (!(options.max_tokens >= 2.0) || !(options.max_tokens <= 1000.0)) {
        return {base::StatusCode::kInvalidArgument,
                "retry throttle max_tokens must be within [2, 1000]"};
    }
    if (!(options.token_ratio > 0.0) || !(options.token_ratio <= 1.0)) {
        return {base::StatusCode::kInvalidArgument,
                "retry throttle token_ratio must be within (0, 1]"};
    }
    return base::Status::okStatus();
}

class RetryThrottler final {
  public:
    RetryThrottler(double max_tokens, double token_ratio)
        : max_tokens_(max_tokens), token_ratio_(token_ratio), tokens_(max_tokens) {}

    // 记一次传输层失败并扣减令牌；返回当前是否仍允许重试。
    bool recordFailure() {
        std::lock_guard lock(mutex_);
        tokens_ = std::max(0.0, tokens_ - 1.0);
        return retriesAllowedLocked();
    }

    // 记一次成功调用并恢复令牌。
    void recordSuccess() {
        std::lock_guard lock(mutex_);
        tokens_ = std::min(max_tokens_, tokens_ + token_ratio_);
    }

    [[nodiscard]] bool retriesAllowed() const {
        std::lock_guard lock(mutex_);
        return retriesAllowedLocked();
    }

    [[nodiscard]] double tokens() const {
        std::lock_guard lock(mutex_);
        return tokens_;
    }

    [[nodiscard]] double maxTokens() const noexcept { return max_tokens_; }
    [[nodiscard]] double tokenRatio() const noexcept { return token_ratio_; }

    void reset() {
        std::lock_guard lock(mutex_);
        tokens_ = max_tokens_;
    }

  private:
    [[nodiscard]] bool retriesAllowedLocked() const noexcept {
        return tokens_ > max_tokens_ * 0.5;
    }

    mutable std::mutex mutex_;
    double max_tokens_;
    double token_ratio_;
    double tokens_;
};

}  // namespace mmrpc::rpc
