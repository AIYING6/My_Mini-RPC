#include "mmrpc/net/event_loop_thread_pool.h"

#include <cassert>
#include <utility>

#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/event_loop_thread.h"

namespace mmrpc::net {

EventLoopThreadPool::EventLoopThreadPool(EventLoop* base_loop, std::string name)
    : base_loop_(base_loop), name_(std::move(name)) {}

EventLoopThreadPool::~EventLoopThreadPool() = default;

void EventLoopThreadPool::start(const ThreadInitCallback& callback) {
    assert(!started_);
    base_loop_->assertInLoopThread();
    started_ = true;

    for (int index = 0; index < thread_count_; ++index) {
        const std::string thread_name = name_ + "-io-" + std::to_string(index);
        auto thread = std::make_unique<EventLoopThread>(callback, thread_name);
        loops_.push_back(thread->startLoop());
        threads_.push_back(std::move(thread));
    }

    if (thread_count_ == 0 && callback) {
        callback(base_loop_);
    }
}

EventLoop* EventLoopThreadPool::getNextLoop() {
    base_loop_->assertInLoopThread();
    EventLoop* loop = base_loop_;
    if (!loops_.empty()) {
        loop = loops_[next_];
        next_ = (next_ + 1) % loops_.size();
    }
    return loop;
}

std::vector<EventLoop*> EventLoopThreadPool::getAllLoops() {
    base_loop_->assertInLoopThread();
    if (loops_.empty()) {
        return {base_loop_};
    }
    return loops_;
}

}  // namespace mmrpc::net
