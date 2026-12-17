#include "mmrpc/net/acceptor.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <system_error>
#include <utility>

#include "mmrpc/net/event_loop.h"

namespace mmrpc::net {

Acceptor::Acceptor(EventLoop* loop, const InetAddress& listen_address, bool reuse_port)
    : loop_(loop),
      accept_socket_(Socket::createNonblocking()),
      accept_channel_(loop, accept_socket_.fd()),
      idle_fd_(::open("/dev/null", O_RDONLY | O_CLOEXEC)) {
    accept_socket_.setReuseAddress(true);
    accept_socket_.setReusePort(reuse_port);
    accept_socket_.bindAddress(listen_address);
    accept_channel_.setReadCallback([this](Timestamp) { handleRead(); });
}

Acceptor::~Acceptor() {
    // If stop() already ran, the channel was removed and the socket closed;
    // touching either again would hit EpollPoller's channels_.at(fd) assert
    // or epoll_ctl on a reused descriptor number.
    if (listening_) {
        stop();
    }
    if (idle_fd_ >= 0) {
        ::close(idle_fd_);
    }
}

void Acceptor::listen() {
    loop_->assertInLoopThread();
    listening_ = true;
    accept_socket_.listen();
    accept_channel_.enableReading();
}

void Acceptor::stop() {
    loop_->assertInLoopThread();
    if (!listening_) {
        return;
    }
    listening_ = false;
    // Order matters: disarm the channel first so no readable event can fire
    // on a descriptor we are about to close. accept_socket_.close() sets
    // fd_=-1, so the Channel's registered fd is now stale — remove() below
    // must still use the original fd, which Channel cached at construction.
    accept_channel_.disableAll();
    accept_channel_.remove();
    accept_socket_.close();
}

void Acceptor::handleRead() {
    loop_->assertInLoopThread();
    while (true) {
        InetAddress peer_address;
        const int connection_fd = accept_socket_.accept(&peer_address);
        if (connection_fd >= 0) {
            if (new_connection_callback_) {
                new_connection_callback_(connection_fd, peer_address);
            } else {
                ::close(connection_fd);
            }
            continue;
        }

        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            break;
        }
        if (errno == EINTR || errno == ECONNABORTED || errno == EPROTO) {
            continue;
        }
        if (errno == EMFILE) {
            ::close(idle_fd_);
            idle_fd_ = accept_socket_.accept(nullptr);
            if (idle_fd_ >= 0) {
                ::close(idle_fd_);
            }
            idle_fd_ = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
            break;
        }
        throw std::system_error(errno, std::generic_category(), "accept4 failed");
    }
}

}  // namespace mmrpc::net
