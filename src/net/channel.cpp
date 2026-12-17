#include "mmrpc/net/channel.h"

#include <poll.h>

#include <cassert>

#include "mmrpc/net/event_loop.h"

namespace mmrpc::net {

const int Channel::kNoneEvent = 0;
const int Channel::kReadEvent = POLLIN | POLLPRI;
const int Channel::kWriteEvent = POLLOUT;

Channel::Channel(EventLoop* loop, int fd) : loop_(loop), fd_(fd) {}

Channel::~Channel() {
    assert(!event_handling_);
}

void Channel::tie(const std::shared_ptr<void>& owner) {
    tie_ = owner;
    tied_ = true;
}

void Channel::handleEvent(Timestamp receive_time) {
    std::shared_ptr<void> guard;
    if (tied_) {
        guard = tie_.lock();
        if (guard) {
            handleEventWithGuard(receive_time);
        }
        return;
    }
    handleEventWithGuard(receive_time);
}

void Channel::handleEventWithGuard(Timestamp receive_time) {
    event_handling_ = true;

    if ((returned_events_ & POLLHUP) != 0 && (returned_events_ & POLLIN) == 0) {
        if (close_callback_) {
            close_callback_();
        }
    }
    if ((returned_events_ & POLLNVAL) != 0 && error_callback_) {
        error_callback_();
    }
    if ((returned_events_ & (POLLERR | POLLNVAL)) != 0 && error_callback_) {
        error_callback_();
    }
    if ((returned_events_ & (POLLIN | POLLPRI | POLLRDHUP)) != 0 && read_callback_) {
        read_callback_(receive_time);
    }
    if ((returned_events_ & POLLOUT) != 0 && write_callback_) {
        write_callback_();
    }

    event_handling_ = false;
}

void Channel::enableReading() {
    events_ |= kReadEvent;
    update();
}

void Channel::disableReading() {
    events_ &= ~kReadEvent;
    update();
}

void Channel::enableWriting() {
    events_ |= kWriteEvent;
    update();
}

void Channel::disableWriting() {
    events_ &= ~kWriteEvent;
    update();
}

void Channel::disableAll() {
    events_ = kNoneEvent;
    update();
}

void Channel::remove() {
    assert(isNoneEvent());
    loop_->removeChannel(this);
}

void Channel::update() { loop_->updateChannel(this); }

}  // namespace mmrpc::net
