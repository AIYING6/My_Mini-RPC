#pragma once

#include <atomic>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/net/callbacks.h"

namespace mmrpc::net {

class Acceptor;
class EventLoop;
class EventLoopThreadPool;
class InetAddress;

class TcpServer final : private base::NonCopyable {
  public:
    using ThreadInitCallback = std::function<void(EventLoop*)>;

    TcpServer(EventLoop* loop, const InetAddress& listen_address, std::string name,
              bool reuse_port = true);
    ~TcpServer();

    void setThreadCount(int thread_count);
    void setThreadInitCallback(ThreadInitCallback callback) {
        thread_init_callback_ = std::move(callback);
    }
    void setConnectionCallback(ConnectionCallback callback) {
        connection_callback_ = std::move(callback);
    }
    void setMessageCallback(MessageCallback callback) { message_callback_ = std::move(callback); }
    void setWriteCompleteCallback(WriteCompleteCallback callback) {
        write_complete_callback_ = std::move(callback);
    }
    // 应用到之后 accept 的所有连接：待发送缓冲从低于 high_water_mark 增长到
    // 不低于该值时，在连接所属 EventLoop 线程回调一次（用于暂停读取/告警）。
    void setHighWaterMarkCallback(HighWaterMarkCallback callback, std::size_t high_water_mark);

    void start();

    // Close the listening socket so new connections are refused at the TCP
    // layer while established connections keep being served. This is the
    // first half of a graceful drain: load balancers see ECONNREFUSED and
    // stop routing to this instance immediately, instead of completing a
    // handshake and receiving an application-level 503 later.
    // Must be called in the loop thread; idempotent; existing connections
    // are unaffected. start() after stopAccepting() is not supported.
    void stopAccepting();

    // True while the listening socket is open. Must be called in the loop
    // thread (reads Acceptor state).
    [[nodiscard]] bool accepting() const noexcept;

    // Snapshot of currently live connections. Must be called in the loop
    // thread (reads the connection map); used by RpcServer's GOAWAY drain
    // broadcast and its timeout close.
    [[nodiscard]] std::vector<TcpConnectionPtr> connectionsSnapshot() const;

  private:
    void newConnection(int socket_fd, const InetAddress& peer_address);
    void removeConnection(const TcpConnectionPtr& connection);
    void removeConnectionInLoop(const TcpConnectionPtr& connection);

    using ConnectionMap = std::map<std::string, TcpConnectionPtr>;

    EventLoop* loop_;
    const std::string ip_port_;
    const std::string name_;
    std::unique_ptr<Acceptor> acceptor_;
    std::shared_ptr<EventLoopThreadPool> thread_pool_;
    ConnectionCallback connection_callback_;
    MessageCallback message_callback_;
    WriteCompleteCallback write_complete_callback_;
    HighWaterMarkCallback high_water_mark_callback_;
    std::size_t high_water_mark_{64U * 1024U * 1024U};
    ThreadInitCallback thread_init_callback_;
    std::atomic_bool started_{false};
    int next_connection_id_{1};
    ConnectionMap connections_;
    // 被 removeConnection 的跨线程 lambda 共享。析构时先置 false 再销毁其他成员，
    // 保证晚到的回调不会解引用已释放的 this。
    std::shared_ptr<std::atomic_bool> alive_{std::make_shared<std::atomic_bool>(true)};
};

}  // namespace mmrpc::net
