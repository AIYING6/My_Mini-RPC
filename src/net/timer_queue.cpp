#include "mmrpc/net/timer_queue.h"

#include <sys/timerfd.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <system_error>
#include <utility>

#include "mmrpc/net/event_loop.h"

namespace mmrpc::net {

namespace {

int createTimerFd() {
    const int fd = ::timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
    if (fd < 0) {
        throw std::system_error(errno, std::generic_category(), "timerfd_create failed");
    }
    return fd;
}

itimerspec makeTimerSpec(Timer::TimePoint expiration) {
    using namespace std::chrono;
    auto delay = expiration - Timer::Clock::now();
    constexpr auto kMinimumDelay = microseconds(100);
    if (delay < kMinimumDelay) {
        delay = kMinimumDelay;
    }

    const auto seconds_part = duration_cast<seconds>(delay);
    const auto nanoseconds_part = duration_cast<nanoseconds>(delay - seconds_part);

    itimerspec specification{};
    specification.it_value.tv_sec = seconds_part.count();
    specification.it_value.tv_nsec = nanoseconds_part.count();
    return specification;
}

}  // namespace

TimerQueue::TimerQueue(EventLoop* loop)
    : loop_(loop), timer_fd_(createTimerFd()), timer_fd_channel_(loop, timer_fd_) {
    timer_fd_channel_.setReadCallback([this](Timestamp) { handleRead(); });
    timer_fd_channel_.enableReading();
}

TimerQueue::~TimerQueue() {
    timer_fd_channel_.disableAll();
    timer_fd_channel_.remove();
    ::close(timer_fd_);
}

TimerId TimerQueue::addTimer(TimerCallback callback, Timer::TimePoint when,
                             Timer::Duration interval) {
    auto timer = std::make_shared<Timer>(std::move(callback), when, interval);
    const TimerId id(timer->sequence());
    loop_->runInLoop([this, timer] { addTimerInLoop(timer); });
    return id;
}

void TimerQueue::cancel(TimerId timer_id) {
    if (!timer_id.valid()) {
        return;
    }
    loop_->runInLoop([this, sequence = timer_id.sequence()] { cancelInLoop(sequence); });
}

void TimerQueue::addTimerInLoop(TimerPtr timer) {
    loop_->assertInLoopThread();
    const bool earliest_changed = insert(timer);
    if (earliest_changed) {
        resetTimerFd(timer->expiration());
    }
}

void TimerQueue::cancelInLoop(std::uint64_t sequence) {
    loop_->assertInLoopThread();
    const auto key_iterator = timer_keys_.find(sequence);
    if (key_iterator != timer_keys_.end()) {
        timers_.erase(key_iterator->second);
        timer_keys_.erase(key_iterator);
    } else if (calling_expired_timers_) {
        cancelling_timers_.insert(sequence);
    }
}

void TimerQueue::handleRead() {
    loop_->assertInLoopThread();
    std::uint64_t expirations = 0;
    const ssize_t count = ::read(timer_fd_, &expirations, sizeof(expirations));
    if (count != static_cast<ssize_t>(sizeof(expirations)) && errno != EAGAIN) {
        throw std::system_error(errno, std::generic_category(), "Failed to read timerfd");
    }

    const auto now = Timer::Clock::now();
    auto expired = getExpired(now);

    calling_expired_timers_ = true;
    cancelling_timers_.clear();
    for (const auto& timer : expired) {
        timer->run();
    }
    calling_expired_timers_ = false;

    reset(expired, now);
}

std::vector<TimerQueue::TimerPtr> TimerQueue::getExpired(Timer::TimePoint now) {
    const Key sentinel{now, UINT64_MAX};
    const auto end = timers_.upper_bound(sentinel);

    std::vector<TimerPtr> expired;
    expired.reserve(static_cast<std::size_t>(std::distance(timers_.begin(), end)));
    for (auto iterator = timers_.begin(); iterator != end; ++iterator) {
        expired.push_back(iterator->second);
        timer_keys_.erase(iterator->second->sequence());
    }
    timers_.erase(timers_.begin(), end);
    return expired;
}

void TimerQueue::reset(const std::vector<TimerPtr>& expired, Timer::TimePoint now) {
    for (const auto& timer : expired) {
        if (timer->repeat() && !cancelling_timers_.contains(timer->sequence())) {
            timer->restart(now);
            (void)insert(timer);
        }
    }

    if (!timers_.empty()) {
        resetTimerFd(timers_.begin()->second->expiration());
    }
}

bool TimerQueue::insert(const TimerPtr& timer) {
    const Key key{timer->expiration(), timer->sequence()};
    const bool earliest_changed = timers_.empty() || key < timers_.begin()->first;
    const auto [iterator, inserted] = timers_.emplace(key, timer);
    assert(inserted);
    (void)iterator;
    timer_keys_[timer->sequence()] = key;
    return earliest_changed;
}

void TimerQueue::resetTimerFd(Timer::TimePoint expiration) const {
    const itimerspec specification = makeTimerSpec(expiration);
    if (::timerfd_settime(timer_fd_, 0, &specification, nullptr) < 0) {
        throw std::system_error(errno, std::generic_category(), "timerfd_settime failed");
    }
}

}  // namespace mmrpc::net
