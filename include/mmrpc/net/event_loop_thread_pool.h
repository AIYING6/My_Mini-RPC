#pragma once

#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "mmrpc/base/noncopyable.h"

namespace mmrpc::net {

class EventLoop;
class EventLoopThread;

class EventLoopThreadPool final : private base::NonCopyable {
  public:
    using ThreadInitCallback = std::function<void(EventLoop*)>;

    EventLoopThreadPool(EventLoop* base_loop, std::string name);
    ~EventLoopThreadPool();

    void setThreadCount(int thread_count) { thread_count_ = thread_count; }
    void start(const ThreadInitCallback& callback = {});

    [[nodiscard]] EventLoop* getNextLoop();
    [[nodiscard]] std::vector<EventLoop*> getAllLoops();
    [[nodiscard]] bool started() const noexcept { return started_; }

  private:
    EventLoop* base_loop_;
    std::string name_;
    bool started_{false};
    int thread_count_{0};
    std::size_t next_{0};
    std::vector<std::unique_ptr<EventLoopThread>> threads_;
    std::vector<EventLoop*> loops_;
};

}  // namespace mmrpc::net
