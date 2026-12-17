#pragma once

#include <sys/epoll.h>

#include <vector>

#include "mmrpc/net/poller.h"

namespace mmrpc::net {

class EpollPoller final : public Poller {
  public:
    explicit EpollPoller(EventLoop* loop);
    ~EpollPoller() override;

    Timestamp poll(std::chrono::milliseconds timeout, ChannelList* active_channels) override;
    void updateChannel(Channel* channel) override;
    void removeChannel(Channel* channel) override;

  private:
    static constexpr int kNew = -1;
    static constexpr int kAdded = 1;
    static constexpr int kDeleted = 2;
    static constexpr int kInitialEventListSize = 16;

    void fillActiveChannels(int event_count, ChannelList* active_channels) const;
    void update(int operation, Channel* channel) const;

    int epoll_fd_;
    std::vector<epoll_event> events_;
};

}  // namespace mmrpc::net
