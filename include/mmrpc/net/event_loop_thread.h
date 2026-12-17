#pragma once

#include <condition_variable>
#include <functional>
#include <mutex>
#include <string>
#include <thread>

#include "mmrpc/base/noncopyable.h"

namespace mmrpc::net {

class EventLoop;

class EventLoopThread final : private base::NonCopyable {
  public:
    using ThreadInitCallback = std::function<void(EventLoop*)>;

    explicit EventLoopThread(ThreadInitCallback callback = {}, std::string name = {});
    ~EventLoopThread();

    EventLoop* startLoop();

  private:
    void threadFunction();

    EventLoop* loop_{nullptr};
    bool exiting_{false};
    std::thread thread_;
    std::mutex mutex_;
    std::condition_variable condition_;
    ThreadInitCallback callback_;
    std::string name_;
};

}  // namespace mmrpc::net
