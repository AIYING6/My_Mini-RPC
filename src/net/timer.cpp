#include "mmrpc/net/timer.h"

namespace mmrpc::net {

std::atomic_uint64_t Timer::next_sequence_{0};

Timer::Timer(TimerCallback callback, TimePoint expiration, Duration interval)
    : callback_(std::move(callback)),
      expiration_(expiration),
      interval_(interval),
      sequence_(++next_sequence_) {}

void Timer::restart(TimePoint now) {
    if (repeat()) {
        expiration_ = now + interval_;
    }
}

}  // namespace mmrpc::net
