#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/net/callbacks.h"
#include "mmrpc/net/timer.h"

namespace mmrpc::net {

class Channel;
class Poller;
class TimerQueue;

/**
 * @brief Reactor 的核心事件循环。
 *
 * 一个 EventLoop 只能由创建它的线程驱动。跨线程任务通过 queueInLoop 投递并由 eventfd 唤醒。
 */
class EventLoop final : private base::NonCopyable {
  public:
    using Functor = std::function<void()>;
    using Clock = std::chrono::steady_clock;

    EventLoop();
    ~EventLoop();

    void loop();
    void quit();

    TimerId runAt(Timer::TimePoint time, TimerCallback callback);
    TimerId runAfter(std::chrono::milliseconds delay, TimerCallback callback);
    TimerId runEvery(std::chrono::milliseconds interval, TimerCallback callback);
    void cancel(TimerId timer_id);

    void runInLoop(Functor callback);
    void queueInLoop(Functor callback);
    [[nodiscard]] std::size_t queueSize() const;

    void updateChannel(Channel* channel);
    void removeChannel(Channel* channel);
    [[nodiscard]] bool hasChannel(Channel* channel) const;

    [[nodiscard]] bool isInLoopThread() const noexcept {
        return thread_id_ == std::this_thread::get_id();
    }
    void assertInLoopThread() const;

    [[nodiscard]] bool eventHandling() const noexcept { return event_handling_; }

  private:
    void wakeup() const;
    void handleRead();
    void doPendingFunctors();

    std::atomic_bool looping_{false};
    std::atomic_bool quit_{false};
    std::atomic_bool calling_pending_functors_{false};
    bool event_handling_{false};
    const std::thread::id thread_id_;

    std::unique_ptr<Poller> poller_;
    std::unique_ptr<TimerQueue> timer_queue_;
    int wakeup_fd_;
    std::unique_ptr<Channel> wakeup_channel_;
    std::vector<Channel*> active_channels_;
    Channel* current_active_channel_{nullptr};

    mutable std::mutex mutex_;
    std::vector<Functor> pending_functors_;
};

}  // namespace mmrpc::net
