#include "mmrpc/net/poller.h"

#include "mmrpc/net/channel.h"
#include "mmrpc/net/epoll_poller.h"
#include "mmrpc/net/event_loop.h"

namespace mmrpc::net {

void Poller::assertInLoopThread() const { owner_loop_->assertInLoopThread(); }

bool Poller::hasChannel(Channel* channel) const {
    assertInLoopThread();
    const auto iterator = channels_.find(channel->fd());
    return iterator != channels_.end() && iterator->second == channel;
}

std::unique_ptr<Poller> Poller::createDefaultPoller(EventLoop* loop) {
    return std::make_unique<EpollPoller>(loop);
}

}  // namespace mmrpc::net
