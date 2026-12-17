#include "mmrpc/net/tcp_client.h"

#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstring>
#include <future>
#include <iostream>
#include <stdexcept>
#include <utility>

#include "mmrpc/base/jitter.h"
#include "mmrpc/net/connector.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/tcp_connection.h"

namespace mmrpc::net {

std::shared_ptr<TcpClient> TcpClient::create(EventLoop* loop,
                                             const InetAddress& server_address,
                                             std::string name) {
    auto client = std::shared_ptr<TcpClient>(
        new TcpClient(loop, server_address, std::move(name)));
    client->initializeConnectorCallbacks();
    return client;
}

TcpClient::TcpClient(EventLoop* loop, InetAddress server_address, std::string name)
    : loop_(loop),
      server_address_(std::move(server_address)),
      name_(std::move(name)),
      connector_(std::make_shared<Connector>(loop_, server_address_)),
      next_reconnect_delay_(reconnect_options_.initial_delay),
      connection_callback_([](const TcpConnectionPtr&) {}),
      message_callback_([](const TcpConnectionPtr&, Buffer* buffer, Timestamp) {
          buffer->retrieveAll();
      }) {}

TcpClient::~TcpClient() { stop(); }

void TcpClient::initializeConnectorCallbacks() {
    const std::weak_ptr<TcpClient> weak_self = shared_from_this();
    connector_->setNewConnectionCallback([weak_self](int socket_fd) {
        if (auto self = weak_self.lock()) {
            self->newConnection(socket_fd);
        } else {
            ::close(socket_fd);
        }
    });
    connector_->setErrorCallback([weak_self](int error_number) {
        if (auto self = weak_self.lock()) {
            self->connectionError(error_number);
        }
    });
}

void TcpClient::connect() {
    connect_requested_.store(true);
    const std::weak_ptr<TcpClient> weak_self = weak_from_this();
    loop_->runInLoop([weak_self] {
        if (auto self = weak_self.lock()) {
            self->cancelReconnectInLoop();
            if (!self->connected()) {
                self->connector_->start();
            }
        }
    });
}

void TcpClient::disconnect() {
    connect_requested_.store(false);
    const std::weak_ptr<TcpClient> weak_self = weak_from_this();
    loop_->runInLoop([weak_self] {
        if (auto self = weak_self.lock()) {
            self->cancelReconnectInLoop();
            const auto current = self->connection();
            if (current) {
                current->shutdown();
            }
        }
    });
}

void TcpClient::stop() {
    connect_requested_.store(false);
    if (!connector_) {
        return;
    }

    if (loop_->isInLoopThread()) {
        cancelReconnectInLoop();
        connector_->stopAndWait();
        const auto current = connection();
        if (current) {
            current->forceClose();
        }
        return;
    }

    auto completion = std::make_shared<std::promise<void>>();
    auto future = completion->get_future();
    // stop() 会等待该任务完成，因此在等待期间 this 的生命周期仍然有效。
    loop_->queueInLoop([this, completion] {
        cancelReconnectInLoop();
        connector_->stopAndWait();
        const auto current = connection();
        if (current) {
            current->forceClose();
        }
        completion->set_value();
    });
    future.wait();
}

void TcpClient::setReconnectOptions(ReconnectOptions options) {
    if (options.initial_delay <= std::chrono::milliseconds::zero()) {
        throw std::invalid_argument("initial_delay must be positive");
    }
    if (options.maximum_delay < options.initial_delay) {
        throw std::invalid_argument("maximum_delay must not be less than initial_delay");
    }
    if (options.multiplier < 1.0) {
        throw std::invalid_argument("multiplier must be at least 1.0");
    }
    if (!(options.jitter_ratio >= 0.0) || !(options.jitter_ratio <= 1.0)) {
        throw std::invalid_argument("jitter_ratio must be within [0, 1]");
    }

    // reconnect_options_ / next_reconnect_delay_ 由 EventLoop 线程在
    // scheduleReconnectInLoop()/resetReconnectStateInLoop() 中读写，
    // 这里可能与重连定时器并发，统一由 mutex_ 保护。
    std::lock_guard lock(mutex_);
    reconnect_options_ = options;
    next_reconnect_delay_ = options.initial_delay;
}

TcpConnectionPtr TcpClient::connection() const {
    std::lock_guard lock(mutex_);
    return connection_;
}

bool TcpClient::connected() const {
    const auto current = connection();
    return current && current->connected();
}

void TcpClient::newConnection(int socket_fd) {
    loop_->assertInLoopThread();
    resetReconnectStateInLoop();

    sockaddr_in local{};
    socklen_t local_length = sizeof(local);
    if (::getsockname(socket_fd, reinterpret_cast<sockaddr*>(&local), &local_length) < 0) {
        local = {};
    }

    const std::string connection_name = name_ + "->" + server_address_.toIpPort();
    auto new_connection = std::make_shared<TcpConnection>(
        loop_, connection_name, socket_fd, InetAddress(local), server_address_);
    new_connection->setConnectionCallback(connection_callback_);
    new_connection->setMessageCallback(message_callback_);
    new_connection->setWriteCompleteCallback(write_complete_callback_);

    const std::weak_ptr<TcpClient> weak_self = shared_from_this();
    new_connection->setCloseCallback([weak_self](const TcpConnectionPtr& closed_connection) {
        if (auto self = weak_self.lock()) {
            self->removeConnection(closed_connection);
            return;
        }
        // TcpClient 已经销毁（典型情形：最后一个外部 shared_ptr 在本连接的
        // connection_callback_ 执行期间被其它线程释放，~RpcChannel/~TcpClient
        // 就在当前 handleClose 中途跑完）。此时仍必须完成连接拆除，否则
        // connectDestroyed() 永远不会执行，Channel 不会被移出 poller，
        // 残留的 fd 映射会在 fd 复用后触发 EpollPoller 的重复注册断言。
        closed_connection->loop()->queueInLoop(
            [closed_connection] { closed_connection->connectDestroyed(); });
    });

    {
        std::lock_guard lock(mutex_);
        connection_ = new_connection;
    }
    new_connection->connectEstablished();
}

void TcpClient::connectionError(int error_number) {
    loop_->assertInLoopThread();
    std::cerr << "TcpClient connection " << server_address_.toIpPort()
              << " failed: " << std::strerror(error_number) << '\n';
    scheduleReconnectInLoop();
}

void TcpClient::removeConnection(const TcpConnectionPtr& closed_connection) {
    loop_->assertInLoopThread();
    {
        std::lock_guard lock(mutex_);
        if (connection_ == closed_connection) {
            connection_.reset();
        }
    }
    loop_->queueInLoop([closed_connection] { closed_connection->connectDestroyed(); });
    scheduleReconnectInLoop();
}

void TcpClient::scheduleReconnectInLoop() {
    loop_->assertInLoopThread();
    ReconnectOptions options;
    std::chrono::milliseconds delay;
    {
        std::lock_guard lock(mutex_);
        if (!connect_requested_.load() || !reconnect_options_.enabled || reconnect_scheduled_) {
            return;
        }
        reconnect_scheduled_ = true;
        options = reconnect_options_;
        const auto base_delay = next_reconnect_delay_;
        delay = base::applyJitter(base_delay, options.jitter_ratio);
        const double multiplied = static_cast<double>(base_delay.count()) * options.multiplier;
        const auto next_count = static_cast<long long>(std::ceil(multiplied));
        next_reconnect_delay_ = std::min(
            options.maximum_delay,
            std::chrono::milliseconds(std::max<long long>(next_count, 1LL)));
    }

    const std::size_t attempt = reconnect_attempts_.fetch_add(1) + 1U;
    if (reconnect_callback_) {
        reconnect_callback_(attempt, delay);
    }

    const std::weak_ptr<TcpClient> weak_self = weak_from_this();
    reconnect_timer_ = loop_->runAfter(delay, [weak_self] {
        if (auto self = weak_self.lock()) {
            self->reconnect_scheduled_ = false;
            self->reconnect_timer_ = {};
            if (self->connect_requested_.load() && !self->connected()) {
                self->connector_->start();
            }
        }
    });
}

void TcpClient::cancelReconnectInLoop() {
    loop_->assertInLoopThread();
    if (reconnect_timer_.valid()) {
        loop_->cancel(reconnect_timer_);
        reconnect_timer_ = {};
    }
    reconnect_scheduled_ = false;
}

void TcpClient::resetReconnectStateInLoop() {
    loop_->assertInLoopThread();
    cancelReconnectInLoop();
    reconnect_attempts_.store(0);
    std::lock_guard lock(mutex_);
    next_reconnect_delay_ = reconnect_options_.initial_delay;
}

}  // namespace mmrpc::net
