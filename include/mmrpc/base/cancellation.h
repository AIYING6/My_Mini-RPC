#pragma once

#include <atomic>
#include <memory>

namespace mmrpc::base {

namespace detail {
struct CancellationState {
    std::atomic_bool requested{false};
};
}  // namespace detail

/**
 * @brief 只读的协作式取消观察对象。
 *
 * CancellationToken 不会强制终止线程。业务代码需要在合适的检查点调用
 * isCancellationRequested()，并尽快返回 CANCELLED。
 */
class CancellationToken {
  public:
    CancellationToken() = default;

    [[nodiscard]] bool isCancellationRequested() const noexcept {
        return state_ && state_->requested.load(std::memory_order_acquire);
    }
    [[nodiscard]] explicit operator bool() const noexcept { return static_cast<bool>(state_); }

  private:
    explicit CancellationToken(std::shared_ptr<detail::CancellationState> state)
        : state_(std::move(state)) {}

    std::shared_ptr<detail::CancellationState> state_;
    friend class CancellationSource;
};

/**
 * @brief CancellationToken 对应的写端。
 *
 * Source 与 Token 共享同一状态。任意线程都可以请求取消，多次请求是幂等的。
 */
class CancellationSource {
  public:
    CancellationSource() : state_(std::make_shared<detail::CancellationState>()) {}

    [[nodiscard]] CancellationToken token() const { return CancellationToken(state_); }

    [[nodiscard]] bool requestCancellation() const noexcept {
        bool expected = false;
        return state_->requested.compare_exchange_strong(
            expected, true, std::memory_order_acq_rel, std::memory_order_acquire);
    }

    [[nodiscard]] bool isCancellationRequested() const noexcept {
        return state_->requested.load(std::memory_order_acquire);
    }

  private:
    std::shared_ptr<detail::CancellationState> state_;
};

}  // namespace mmrpc::base
