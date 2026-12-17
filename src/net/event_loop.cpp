#include "mmrpc/net/event_loop.h"

#include <sys/eventfd.h>
#include <unistd.h>

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <cstdint>
#include <stdexcept>
#include <system_error>
#include <utility>

#include "mmrpc/net/channel.h"
#include "mmrpc/net/poller.h"
#include "mmrpc/net/timer_queue.h"

namespace mmrpc::net {

namespace {

thread_local EventLoop* current_thread_loop = nullptr;
constexpr auto kPollTimeout = std::chrono::seconds(10);

int createEventFd() {
    const int fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (fd < 0) {
        throw std::system_error(errno, std::generic_category(), "eventfd failed");
    }
    return fd;
}

}  // namespace

EventLoop::EventLoop()
    : thread_id_(std::this_thread::get_id()),
      poller_(Poller::createDefaultPoller(this)),
      timer_queue_(std::make_unique<TimerQueue>(this)),
      wakeup_fd_(createEventFd()),
      wakeup_channel_(std::make_unique<Channel>(this, wakeup_fd_)) {
    if (current_thread_loop != nullptr) {
        throw std::logic_error("Only one EventLoop may exist per thread");
    }
    current_thread_loop = this;
    wakeup_channel_->setReadCallback([this](Timestamp) { handleRead(); });
    wakeup_channel_->enableReading();
}

EventLoop::~EventLoop() {
    assert(!looping_.load());
    wakeup_channel_->disableAll();
    wakeup_channel_->remove();
    ::close(wakeup_fd_);
    current_thread_loop = nullptr;
}

void EventLoop::loop() {
    assertInLoopThread();
    if (looping_.exchange(true)) {
        throw std::logic_error("EventLoop::loop cannot be entered twice");
    }

    quit_.store(false);
    while (!quit_.load()) {
        active_channels_.clear();
        const Timestamp poll_return_time =
            poller_->poll(std::chrono::duration_cast<std::chrono::milliseconds>(kPollTimeout),
                          &active_channels_);

        event_handling_ = true;
        for (Channel* channel : active_channels_) {
            current_active_channel_ = channel;
            channel->handleEvent(poll_return_time);
        }
        current_active_channel_ = nullptr;
        event_handling_ = false;

        doPendingFunctors();
    }
    looping_.store(false);
}

void EventLoop::quit() {
    quit_.store(true);
    if (!isInLoopThread()) {
        wakeup();
    }
}

TimerId EventLoop::runAt(Timer::TimePoint time, TimerCallback callback) {
    return timer_queue_->addTimer(std::move(callback), time, Timer::Duration::zero());
}

TimerId EventLoop::runAfter(std::chrono::milliseconds delay, TimerCallback callback) {
    return runAt(Clock::now() + delay, std::move(callback));
}

TimerId EventLoop::runEvery(std::chrono::milliseconds interval, TimerCallback callback) {
    return timer_queue_->addTimer(std::move(callback), Clock::now() + interval, interval);
}

void EventLoop::cancel(TimerId timer_id) { timer_queue_->cancel(timer_id); }

void EventLoop::runInLoop(Functor callback) {
    if (isInLoopThread()) {
        callback();
    } else {
        queueInLoop(std::move(callback));
    }
}

void EventLoop::queueInLoop(Functor callback) {
    {
        std::lock_guard lock(mutex_);
        pending_functors_.push_back(std::move(callback));
    }

    if (!isInLoopThread() || calling_pending_functors_.load()) {
        wakeup();
    }
}

std::size_t EventLoop::queueSize() const {
    std::lock_guard lock(mutex_);
    return pending_functors_.size();
}

void EventLoop::updateChannel(Channel* channel) {
    assert(channel->ownerLoop() == this);
    assertInLoopThread();
    poller_->updateChannel(channel);
}

void EventLoop::removeChannel(Channel* channel) {
    assert(channel->ownerLoop() == this);
    assertInLoopThread();
    if (event_handling_) {
        assert(current_active_channel_ == channel ||
               std::find(active_channels_.begin(), active_channels_.end(), channel) ==
                   active_channels_.end());
    }
    poller_->removeChannel(channel);
}

bool EventLoop::hasChannel(Channel* channel) const {
    assert(channel->ownerLoop() == this);
    assertInLoopThread();
    return poller_->hasChannel(channel);
}

void EventLoop::assertInLoopThread() const {
    if (!isInLoopThread()) {
        throw std::logic_error("Operation must run on the EventLoop thread");
    }
}

void EventLoop::wakeup() const {
    const std::uint64_t one = 1;
    const ssize_t count = ::write(wakeup_fd_, &one, sizeof(one));
    if (count != static_cast<ssize_t>(sizeof(one)) && errno != EAGAIN) {
        throw std::system_error(errno, std::generic_category(), "Failed to write eventfd");
    }
}

void EventLoop::handleRead() {
    std::uint64_t value = 0;
    const ssize_t count = ::read(wakeup_fd_, &value, sizeof(value));
    if (count != static_cast<ssize_t>(sizeof(value)) && errno != EAGAIN) {
        throw std::system_error(errno, std::generic_category(), "Failed to read eventfd");
    }
}

void EventLoop::doPendingFunctors() {
    std::vector<Functor> functors;
    calling_pending_functors_.store(true);
    {
        std::lock_guard lock(mutex_);
        functors.swap(pending_functors_);
    }
    for (const auto& functor : functors) {
        functor();
    }
    calling_pending_functors_.store(false);
}

}  // namespace mmrpc::net
