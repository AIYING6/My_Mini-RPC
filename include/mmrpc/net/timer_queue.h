#pragma once

#include <map>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/net/channel.h"
#include "mmrpc/net/timer.h"

namespace mmrpc::net {

class EventLoop;

/**
 * @brief 每个 EventLoop 私有的定时器队列。
 *
 * 使用最小有序容器找到最近到期 Timer，并通过 timerfd 将时间事件统一纳入 epoll。
 */
class TimerQueue final : private base::NonCopyable {
  public:
    explicit TimerQueue(EventLoop* loop);
    ~TimerQueue();

    TimerId addTimer(TimerCallback callback, Timer::TimePoint when, Timer::Duration interval);
    void cancel(TimerId timer_id);

  private:
    using Key = std::pair<Timer::TimePoint, std::uint64_t>;
    using TimerPtr = std::shared_ptr<Timer>;
    using TimerMap = std::map<Key, TimerPtr>;

    void addTimerInLoop(TimerPtr timer);
    void cancelInLoop(std::uint64_t sequence);
    void handleRead();
    [[nodiscard]] std::vector<TimerPtr> getExpired(Timer::TimePoint now);
    void reset(const std::vector<TimerPtr>& expired, Timer::TimePoint now);
    [[nodiscard]] bool insert(const TimerPtr& timer);
    void resetTimerFd(Timer::TimePoint expiration) const;

    EventLoop* loop_;
    const int timer_fd_;
    Channel timer_fd_channel_;
    TimerMap timers_;
    std::unordered_map<std::uint64_t, Key> timer_keys_;
    bool calling_expired_timers_{false};
    std::unordered_set<std::uint64_t> cancelling_timers_;
};

}  // namespace mmrpc::net
