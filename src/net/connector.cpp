#include "mmrpc/net/connector.h"

#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <future>
#include <utility>

#include "mmrpc/net/channel.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/socket.h"

namespace mmrpc::net {

Connector::Connector(EventLoop* loop, InetAddress server_address)
    : loop_(loop), server_address_(std::move(server_address)) {}

Connector::~Connector() {
    // 正常使用时 TcpClient 会先调用 stopAndWait，使 Channel 在所属 EventLoop 中移除。
    if (socket_fd_ >= 0) {
        ::close(socket_fd_);
    }
}

void Connector::start() {
    auto self = shared_from_this();
    loop_->runInLoop([self] { self->startInLoop(); });
}

void Connector::stopAndWait() {
    auto self = shared_from_this();
    if (loop_->isInLoopThread()) {
        stopInLoop();
        return;
    }

    auto completion = std::make_shared<std::promise<void>>();
    auto future = completion->get_future();
    loop_->queueInLoop([self, completion] {
        self->stopInLoop();
        completion->set_value();
    });
    future.wait();
}

void Connector::startInLoop() {
    loop_->assertInLoopThread();
    if (state_ != State::kDisconnected) {
        return;
    }
    connectSocket();
}

void Connector::connectSocket() {
    loop_->assertInLoopThread();
    const int socket_fd = Socket::createNonblocking();
    const int result = ::connect(socket_fd, server_address_.sockaddrPtr(), server_address_.length());
    const int saved_errno = result == 0 ? 0 : errno;

    if (result == 0 || saved_errno == EINPROGRESS || saved_errno == EINTR ||
        saved_errno == EISCONN) {
        connecting(socket_fd);
        return;
    }

    ::close(socket_fd);
    if (error_callback_) {
        error_callback_(saved_errno);
    }
}

void Connector::connecting(int socket_fd) {
    state_ = State::kConnecting;
    socket_fd_ = socket_fd;
    channel_ = std::make_shared<Channel>(loop_, socket_fd_);
    auto self = shared_from_this();
    channel_->tie(self);
    channel_->setWriteCallback([self] { self->handleWrite(); });
    channel_->setErrorCallback([self] { self->handleError(); });
    channel_->enableWriting();
}

void Connector::handleWrite() {
    loop_->assertInLoopThread();
    if (state_ != State::kConnecting) {
        return;
    }

    const int error_number = socketError();
    if (error_number != 0) {
        handleError();
        return;
    }

    const int connected_fd = socket_fd_;
    socket_fd_ = -1;
    // Connector 只负责建连；fd 交给 TcpClient 后自身重新回到可发起连接的状态。
    state_ = State::kDisconnected;

    auto channel_to_release = channel_;
    channel_->disableAll();
    channel_->remove();
    channel_.reset();
    // 推迟最后一个引用的释放，避免在 Channel 正在执行回调时析构。
    loop_->queueInLoop([channel_to_release] {});

    if (new_connection_callback_) {
        new_connection_callback_(connected_fd);
    } else {
        ::close(connected_fd);
    }
}

void Connector::handleError() {
    loop_->assertInLoopThread();
    const int error_number = socketError();
    cleanupChannelAndSocket();
    state_ = State::kDisconnected;
    if (error_callback_) {
        error_callback_(error_number == 0 ? ECONNREFUSED : error_number);
    }
}

void Connector::stopInLoop() {
    loop_->assertInLoopThread();
    if (state_ == State::kConnecting) {
        cleanupChannelAndSocket();
    }
    state_ = State::kDisconnected;
}

void Connector::cleanupChannelAndSocket() {
    if (channel_) {
        auto channel_to_release = channel_;
        channel_->disableAll();
        channel_->remove();
        channel_.reset();
        loop_->queueInLoop([channel_to_release] {});
    }
    if (socket_fd_ >= 0) {
        ::close(socket_fd_);
        socket_fd_ = -1;
    }
}

int Connector::socketError() const {
    if (socket_fd_ < 0) {
        return 0;
    }
    int error_number = 0;
    socklen_t length = sizeof(error_number);
    if (::getsockopt(socket_fd_, SOL_SOCKET, SO_ERROR, &error_number, &length) < 0) {
        return errno;
    }
    return error_number;
}

}  // namespace mmrpc::net
