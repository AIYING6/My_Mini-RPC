#pragma once

#include <chrono>
#include <memory>
#include <unordered_map>
#include <vector>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/net/callbacks.h"

namespace mmrpc::net {

class Channel;
class EventLoop;

/**
 * @brief IO 多路复用器抽象。
 *
 * 当前 Linux 实现是 EpollPoller。抽象层让 EventLoop 不直接依赖 epoll 细节。
 */
class Poller : private base::NonCopyable {
  public:
    using ChannelList = std::vector<Channel*>;

    explicit Poller(EventLoop* owner_loop) : owner_loop_(owner_loop) {}
    virtual ~Poller() = default;

    virtual Timestamp poll(std::chrono::milliseconds timeout, ChannelList* active_channels) = 0;
    virtual void updateChannel(Channel* channel) = 0;
    virtual void removeChannel(Channel* channel) = 0;

    [[nodiscard]] bool hasChannel(Channel* channel) const;
    [[nodiscard]] static std::unique_ptr<Poller> createDefaultPoller(EventLoop* loop);

  protected:
    using ChannelMap = std::unordered_map<int, Channel*>;
    void assertInLoopThread() const;
    ChannelMap channels_;

  private:
    EventLoop* owner_loop_;
};

}  // namespace mmrpc::net
