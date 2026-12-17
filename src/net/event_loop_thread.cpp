#include "mmrpc/net/event_loop_thread.h"

#include <cassert>
#include <utility>

#include "mmrpc/net/event_loop.h"

namespace mmrpc::net {

EventLoopThread::EventLoopThread(ThreadInitCallback callback, std::string name)
    : callback_(std::move(callback)), name_(std::move(name)) {}

EventLoopThread::~EventLoopThread() {
    {
        std::lock_guard lock(mutex_);
        exiting_ = true;
        // 必须在 mutex 保护下调用 quit：IO 线程退出 loop() 后也要取得同一把锁
        // 才能把 loop_ 清空。这样 EventLoop 在 quit() 写 eventfd 完成前不会析构并 close fd。
        if (loop_ != nullptr) {
            loop_->quit();
        }
    }
    if (thread_.joinable()) {
        thread_.join();
    }
}

EventLoop* EventLoopThread::startLoop() {
    assert(!thread_.joinable());
    thread_ = std::thread([this] { threadFunction(); });

    EventLoop* loop = nullptr;
    {
        std::unique_lock lock(mutex_);
        condition_.wait(lock, [this] { return loop_ != nullptr; });
        loop = loop_;
    }
    return loop;
}

void EventLoopThread::threadFunction() {
    EventLoop loop;
    if (callback_) {
        callback_(&loop);
    }

    {
        std::lock_guard lock(mutex_);
        loop_ = &loop;
        condition_.notify_one();
    }

    loop.loop();

    {
        std::lock_guard lock(mutex_);
        loop_ = nullptr;
    }
}

}  // namespace mmrpc::net
