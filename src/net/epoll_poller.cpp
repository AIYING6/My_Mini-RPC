#include "mmrpc/net/epoll_poller.h"

#include <unistd.h>

#include <cassert>
#include <cerrno>
#include <stdexcept>
#include <system_error>

#include "mmrpc/net/channel.h"

namespace mmrpc::net {

namespace {

int createEpollFd() {
    const int fd = ::epoll_create1(EPOLL_CLOEXEC);
    if (fd < 0) {
        throw std::system_error(errno, std::generic_category(), "epoll_create1 failed");
    }
    return fd;
}

}  // namespace

EpollPoller::EpollPoller(EventLoop* loop)
    : Poller(loop), epoll_fd_(createEpollFd()), events_(kInitialEventListSize) {}

EpollPoller::~EpollPoller() { ::close(epoll_fd_); }

Timestamp EpollPoller::poll(std::chrono::milliseconds timeout, ChannelList* active_channels) {
    assertInLoopThread();
    const int event_count = ::epoll_wait(epoll_fd_, events_.data(),
                                         static_cast<int>(events_.size()),
                                         static_cast<int>(timeout.count()));
    const Timestamp now = std::chrono::steady_clock::now();
    if (event_count > 0) {
        fillActiveChannels(event_count, active_channels);
        if (static_cast<std::size_t>(event_count) == events_.size()) {
            events_.resize(events_.size() * 2);
        }
    } else if (event_count < 0 && errno != EINTR) {
        throw std::system_error(errno, std::generic_category(), "epoll_wait failed");
    }
    return now;
}

void EpollPoller::fillActiveChannels(int event_count, ChannelList* active_channels) const {
    for (int index = 0; index < event_count; ++index) {
        auto* channel = static_cast<Channel*>(events_[static_cast<std::size_t>(index)].data.ptr);
        channel->setReturnedEvents(static_cast<int>(events_[static_cast<std::size_t>(index)].events));
        active_channels->push_back(channel);
    }
}

void EpollPoller::updateChannel(Channel* channel) {
    assertInLoopThread();
    const int index = channel->index();
    if (index == kNew || index == kDeleted) {
        if (index == kNew) {
            assert(channels_.find(channel->fd()) == channels_.end());
            channels_[channel->fd()] = channel;
        } else {
            assert(channels_.at(channel->fd()) == channel);
        }
        channel->setIndex(kAdded);
        update(EPOLL_CTL_ADD, channel);
        return;
    }

    assert(index == kAdded);
    if (channel->isNoneEvent()) {
        update(EPOLL_CTL_DEL, channel);
        channel->setIndex(kDeleted);
    } else {
        update(EPOLL_CTL_MOD, channel);
    }
}

void EpollPoller::removeChannel(Channel* channel) {
    assertInLoopThread();
    const int fd = channel->fd();
    assert(channels_.at(fd) == channel);
    assert(channel->isNoneEvent());

    const int index = channel->index();
    assert(index == kAdded || index == kDeleted);
    channels_.erase(fd);

    if (index == kAdded) {
        update(EPOLL_CTL_DEL, channel);
    }
    channel->setIndex(kNew);
}

void EpollPoller::update(int operation, Channel* channel) const {
    epoll_event event{};
    event.events = static_cast<std::uint32_t>(channel->events());
    event.data.ptr = channel;
    if (::epoll_ctl(epoll_fd_, operation, channel->fd(), &event) < 0) {
        throw std::system_error(errno, std::generic_category(), "epoll_ctl failed");
    }
}

}  // namespace mmrpc::net
