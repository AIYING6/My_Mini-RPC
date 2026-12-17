#include "mmrpc/net/tcp_server.h"

#include <sys/socket.h>

#include <cassert>
#include <cstdio>
#include <latch>
#include <utility>

#include "mmrpc/net/acceptor.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/event_loop_thread_pool.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/net/tcp_connection.h"

namespace mmrpc::net {

TcpServer::TcpServer(EventLoop* loop, const InetAddress& listen_address, std::string name,
                     bool reuse_port)
    : loop_(loop),
      ip_port_(listen_address.toIpPort()),
      name_(std::move(name)),
      acceptor_(std::make_unique<Acceptor>(loop, listen_address, reuse_port)),
      thread_pool_(std::make_shared<EventLoopThreadPool>(loop, name_)),
      connection_callback_([](const TcpConnectionPtr&) {}),
      message_callback_([](const TcpConnectionPtr&, Buffer* buffer, Timestamp) {
          buffer->retrieveAll();
      }) {
    acceptor_->setNewConnectionCallback(
        [this](int socket_fd, const InetAddress& peer_address) {
            newConnection(socket_fd, peer_address);
        });
}

TcpServer::~TcpServer() {
    loop_->assertInLoopThread();

    // 1. 先把存活标志关掉。已经投递到 base loop 但尚未执行的 removeConnection
    //    lambda 会在执行时看到 false 并直接返回，不再触碰 this。
    alive_->store(false);

    // 2. 对每条连接，在其所属 IO 线程上同步完成 connectDestroyed。
    //    必须等待：否则 connections_ 析构导致 TcpConnection 引用计数归零时，
    //    IO 线程可能还没把 state_ 切到 kDisconnected，~TcpConnection 的 assert 会触发。
    for (auto& [name, connection] : connections_) {
        (void)name;
        EventLoop* io_loop = connection->loop();
        std::latch destroyed{1};
        io_loop->runInLoop([connection, &destroyed] {
            connection->connectDestroyed();
            destroyed.count_down();
        });
        destroyed.wait();
    }
    connections_.clear();
}

void TcpServer::setThreadCount(int thread_count) {
    assert(thread_count >= 0);
    thread_pool_->setThreadCount(thread_count);
}

void TcpServer::setHighWaterMarkCallback(HighWaterMarkCallback callback,
                                         std::size_t high_water_mark) {
    high_water_mark_callback_ = std::move(callback);
    high_water_mark_ = high_water_mark;
}

void TcpServer::start() {
    if (!started_.exchange(true)) {
        thread_pool_->start(thread_init_callback_);
        assert(!acceptor_->listening());
        loop_->runInLoop([this] { acceptor_->listen(); });
    }
}

void TcpServer::stopAccepting() {
    loop_->assertInLoopThread();
    acceptor_->stop();
}

bool TcpServer::accepting() const noexcept {
    return acceptor_->listening();
}

std::vector<TcpConnectionPtr> TcpServer::connectionsSnapshot() const {
    loop_->assertInLoopThread();
    std::vector<TcpConnectionPtr> connections;
    connections.reserve(connections_.size());
    for (const auto& [name, connection] : connections_) {
        (void)name;
        connections.push_back(connection);
    }
    return connections;
}

void TcpServer::newConnection(int socket_fd, const InetAddress& peer_address) {
    loop_->assertInLoopThread();
    EventLoop* io_loop = thread_pool_->getNextLoop();

    char connection_id[64];
    std::snprintf(connection_id, sizeof(connection_id), "#%d", next_connection_id_++);
    const std::string connection_name = name_ + ip_port_ + connection_id;

    sockaddr_in local{};
    socklen_t address_length = sizeof(local);
    if (::getsockname(socket_fd, reinterpret_cast<sockaddr*>(&local), &address_length) < 0) {
        local = {};
    }
    const InetAddress local_address(local);

    auto connection = std::make_shared<TcpConnection>(io_loop, connection_name, socket_fd,
                                                      local_address, peer_address);
    connections_[connection_name] = connection;
    connection->setConnectionCallback(connection_callback_);
    connection->setMessageCallback(message_callback_);
    connection->setWriteCompleteCallback(write_complete_callback_);
    if (high_water_mark_callback_) {
        connection->setHighWaterMarkCallback(high_water_mark_callback_, high_water_mark_);
    }
    connection->setCloseCallback(
        [this](const TcpConnectionPtr& closed_connection) {
            removeConnection(closed_connection);
        });

    io_loop->runInLoop([connection] { connection->connectEstablished(); });
}

void TcpServer::removeConnection(const TcpConnectionPtr& connection) {
    // alive_ 让 lambda 在 TcpServer 析构后安全地变成 no-op：
    // ~TcpServer 先置 false，再逐条同步 connectDestroyed；若本 lambda 排在
    // 析构之后才被 base loop 执行，捕获的 alive_ 已为 false，不会解引用 this。
    loop_->runInLoop([this, alive = alive_, connection] {
        if (!alive->load()) {
            return;
        }
        removeConnectionInLoop(connection);
    });
}

void TcpServer::removeConnectionInLoop(const TcpConnectionPtr& connection) {
    loop_->assertInLoopThread();
    connections_.erase(connection->name());
    EventLoop* io_loop = connection->loop();
    io_loop->queueInLoop([connection] { connection->connectDestroyed(); });
}

}  // namespace mmrpc::net
