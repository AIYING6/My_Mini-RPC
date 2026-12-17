#include "mmrpc/net/tcp_connection.h"

#include <sys/socket.h>
#include <unistd.h>

#include <cassert>
#include <cerrno>
#include <cstring>
#include <iostream>
#include <system_error>
#include <utility>

#include "mmrpc/net/channel.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/socket.h"

namespace mmrpc::net {

namespace {

void defaultConnectionCallback(const TcpConnectionPtr&) {}
void defaultMessageCallback(const TcpConnectionPtr&, Buffer* buffer, Timestamp) {
    buffer->retrieveAll();
}

}  // namespace

TcpConnection::TcpConnection(EventLoop* loop, std::string name, int socket_fd,
                             const InetAddress& local_address,
                             const InetAddress& peer_address)
    : loop_(loop),
      name_(std::move(name)),
      socket_(std::make_unique<Socket>(socket_fd)),
      channel_(std::make_unique<Channel>(loop, socket_fd)),
      local_address_(local_address),
      peer_address_(peer_address),
      connection_callback_(defaultConnectionCallback),
      message_callback_(defaultMessageCallback) {
    channel_->setReadCallback([this](Timestamp time) { handleRead(time); });
    channel_->setWriteCallback([this] { handleWrite(); });
    channel_->setCloseCallback([this] { handleClose(); });
    channel_->setErrorCallback([this] { handleError(); });
    socket_->setKeepAlive(true);
}

TcpConnection::~TcpConnection() {
    assert(state_.load() == State::kDisconnected);
}

void TcpConnection::send(std::string_view message) {
    if (!connected()) {
        return;
    }

    if (loop_->isInLoopThread()) {
        sendInLoop(message);
        return;
    }

    // string_view 不拥有数据。跨线程任务可能稍后才执行，因此必须复制消息。
    auto self = shared_from_this();
    std::string owned_message(message);
    loop_->queueInLoop(
        [self, message = std::move(owned_message)] { self->sendInLoop(message); });
}

void TcpConnection::shutdown() {
    if (state_.load() == State::kConnected) {
        setState(State::kDisconnecting);
        auto self = shared_from_this();
        loop_->runInLoop([self] { self->shutdownInLoop(); });
    }
}

void TcpConnection::forceClose() {
    if (state_.load() == State::kConnected || state_.load() == State::kDisconnecting) {
        setState(State::kDisconnecting);
        auto self = shared_from_this();
        // owner EventLoop 内直接执行，跨线程时再投递。这样停止客户端时可以建立明确的关闭握手。
        loop_->runInLoop([self] { self->forceCloseInLoop(); });
    }
}

void TcpConnection::setTcpNoDelay(bool enabled) { socket_->setTcpNoDelay(enabled); }

void TcpConnection::pauseReading() {
    loop_->assertInLoopThread();
    if (state_.load() != State::kConnected || !reading_) {
        return;
    }
    channel_->disableReading();
    reading_ = false;
    backpressure_paused_ = true;
}

void TcpConnection::resumeReading() {
    loop_->assertInLoopThread();
    if (state_.load() != State::kConnected || !backpressure_paused_) {
        return;
    }
    backpressure_paused_ = false;
    if (!reading_) {
        channel_->enableReading();
        reading_ = true;
    }
}

void TcpConnection::connectEstablished() {
    loop_->assertInLoopThread();
    assert(state_.load() == State::kConnecting);
    setState(State::kConnected);
    channel_->tie(shared_from_this());
    channel_->enableReading();
    // 默认关闭 Nagle。RPC 帧小且一次 write 即可发出，Nagle 只会在对端未 ACK 时
    // 把后续小帧延迟到 40ms；请求-响应模式下这个延迟直接叠加到 RTT 上。
    // 调用方若明确需要批量合并，可在 connectEstablished 后 setTcpNoDelay(false)。
    socket_->setTcpNoDelay(true);
    connection_callback_(shared_from_this());
}

void TcpConnection::connectDestroyed() {
    loop_->assertInLoopThread();
    if (state_.load() == State::kConnected) {
        setState(State::kDisconnected);
        channel_->disableAll();
        connection_callback_(shared_from_this());
    }
    channel_->remove();
}

void TcpConnection::handleRead(Timestamp receive_time) {
    loop_->assertInLoopThread();
    int saved_errno = 0;
    const ssize_t bytes_read = input_buffer_.readFd(channel_->fd(), &saved_errno);
    if (bytes_read > 0) {
        message_callback_(shared_from_this(), &input_buffer_, receive_time);
    } else if (bytes_read == 0) {
        handleClose();
    } else if (saved_errno != EAGAIN && saved_errno != EWOULDBLOCK) {
        errno = saved_errno;
        handleError();
    }
}

void TcpConnection::handleWrite() {
    loop_->assertInLoopThread();
    if (!channel_->isWriting()) {
        return;
    }

    int saved_errno = 0;
    const ssize_t bytes_written = output_buffer_.writeFd(channel_->fd(), &saved_errno);
    if (bytes_written > 0) {
        output_buffer_.retrieve(static_cast<std::size_t>(bytes_written));
        if (output_buffer_.readableBytes() == 0) {
            channel_->disableWriting();
            // Output drained: undo a backpressure read pause taken when the
            // buffer crossed the high-water mark. No-op in the normal path.
            resumeReading();
            if (write_complete_callback_) {
                auto self = shared_from_this();
                loop_->queueInLoop([self, callback = write_complete_callback_] { callback(self); });
            }
            if (state_.load() == State::kDisconnecting) {
                shutdownInLoop();
            }
        }
    } else if (saved_errno != EAGAIN && saved_errno != EWOULDBLOCK) {
        std::cerr << "TcpConnection write failed: " << std::strerror(saved_errno) << '\n';
    }
}

void TcpConnection::handleClose() {
    loop_->assertInLoopThread();
    assert(state_.load() == State::kConnected || state_.load() == State::kDisconnecting);
    setState(State::kDisconnected);
    channel_->disableAll();

    const auto self = shared_from_this();
    connection_callback_(self);
    if (close_callback_) {
        close_callback_(self);
    }
}

void TcpConnection::handleError() {
    int socket_error = 0;
    socklen_t option_length = sizeof(socket_error);
    if (::getsockopt(channel_->fd(), SOL_SOCKET, SO_ERROR, &socket_error, &option_length) < 0) {
        socket_error = errno;
    }
    std::cerr << "Connection " << name_ << " error: " << std::strerror(socket_error) << '\n';
}

void TcpConnection::sendInLoop(std::string_view message) {
    loop_->assertInLoopThread();
    if (state_.load() == State::kDisconnected) {
        return;
    }

    ssize_t bytes_written = 0;
    std::size_t remaining = message.size();
    bool fault_error = false;

    if (!channel_->isWriting() && output_buffer_.readableBytes() == 0) {
        // A peer that resets the connection must surface as EPIPE, not kill the process.
        bytes_written = sendNoSigPipe(channel_->fd(), message.data(), message.size());
        if (bytes_written >= 0) {
            remaining = message.size() - static_cast<std::size_t>(bytes_written);
            if (remaining == 0 && write_complete_callback_) {
                auto self = shared_from_this();
                loop_->queueInLoop([self, callback = write_complete_callback_] { callback(self); });
            }
        } else {
            bytes_written = 0;
            if (errno != EWOULDBLOCK && errno != EAGAIN) {
                if (errno == EPIPE || errno == ECONNRESET) {
                    fault_error = true;
                }
            }
        }
    }

    if (!fault_error && remaining > 0) {
        const std::size_t previous_size = output_buffer_.readableBytes();
        if (previous_size + remaining >= high_water_mark_ && previous_size < high_water_mark_ &&
            high_water_mark_callback_) {
            auto self = shared_from_this();
            const std::size_t new_size = previous_size + remaining;
            loop_->queueInLoop(
                [self, callback = high_water_mark_callback_, new_size] { callback(self, new_size); });
        }
        output_buffer_.append(message.data() + bytes_written, remaining);
        if (!channel_->isWriting()) {
            channel_->enableWriting();
        }
    }
}

void TcpConnection::shutdownInLoop() {
    loop_->assertInLoopThread();
    if (!channel_->isWriting()) {
        socket_->shutdownWrite();
    }
}

void TcpConnection::forceCloseInLoop() {
    loop_->assertInLoopThread();
    if (state_.load() == State::kConnected || state_.load() == State::kDisconnecting) {
        handleClose();
    }
}

}  // namespace mmrpc::net
