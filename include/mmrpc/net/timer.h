#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <utility>

#include "mmrpc/net/callbacks.h"

namespace mmrpc::net {

class Timer {
  public:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;
    using Duration = Clock::duration;

    Timer(TimerCallback callback, TimePoint expiration, Duration interval);

    void run() const { callback_(); }
    [[nodiscard]] TimePoint expiration() const noexcept { return expiration_; }
    [[nodiscard]] bool repeat() const noexcept { return interval_ > Duration::zero(); }
    [[nodiscard]] std::uint64_t sequence() const noexcept { return sequence_; }
    void restart(TimePoint now);

  private:
    TimerCallback callback_;
    TimePoint expiration_;
    const Duration interval_;
    const std::uint64_t sequence_;
    static std::atomic_uint64_t next_sequence_;
};

class TimerId {
  public:
    TimerId() = default;
    explicit TimerId(std::uint64_t sequence) : sequence_(sequence) {}
    [[nodiscard]] std::uint64_t sequence() const noexcept { return sequence_; }
    [[nodiscard]] bool valid() const noexcept { return sequence_ != 0; }

  private:
    std::uint64_t sequence_{0};
};

}  // namespace mmrpc::net
