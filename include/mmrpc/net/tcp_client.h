#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <string>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/net/callbacks.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/net/timer.h"

namespace mmrpc::net {

class Connector;
class EventLoop;

/**
 * @brief TcpClient 自动重连参数。
 *
 * 重连只在 connect() 仍然有效时发生。disconnect() 和 stop() 会取消后续重连。
 */
struct ReconnectOptions {
    bool enabled{true};
    std::chrono::milliseconds initial_delay{100};
    std::chrono::milliseconds maximum_delay{5000};
    double multiplier{2.0};
    // 每次重连延迟叠加 ±jitter_ratio 对称抖动（取值 [0, 1]），避免多个客户端在
    // 服务端重启/GOAWAY 后同一时刻集中重连。
    double jitter_ratio{0.2};
};

/**
 * @brief 在一个 EventLoop 中建立并管理一条客户端 TCP 连接，并在非主动断开后按指数退避重连。
 *
 *   非阻塞 connect、EventLoop Timer、指数退避、连接生命周期、线程封闭。
 */
class TcpClient final : private base::NonCopyable,
                        public std::enable_shared_from_this<TcpClient> {
  public:
    using ReconnectCallback =
        std::function<void(std::size_t attempt, std::chrono::milliseconds delay)>;

    static std::shared_ptr<TcpClient> create(EventLoop* loop,
                                             const InetAddress& server_address,
                                             std::string name);
    ~TcpClient();

    void connect();
    void disconnect();
    void stop();

    void setReconnectOptions(ReconnectOptions options);
    void setReconnectCallback(ReconnectCallback callback) {
        reconnect_callback_ = std::move(callback);
    }

    void setConnectionCallback(ConnectionCallback callback) {
        connection_callback_ = std::move(callback);
    }
    void setMessageCallback(MessageCallback callback) { message_callback_ = std::move(callback); }
    void setWriteCompleteCallback(WriteCompleteCallback callback) {
        write_complete_callback_ = std::move(callback);
    }

    [[nodiscard]] TcpConnectionPtr connection() const;
    [[nodiscard]] bool connected() const;
    [[nodiscard]] std::size_t reconnectAttemptCount() const noexcept {
        return reconnect_attempts_.load();
    }

  private:
    TcpClient(EventLoop* loop, InetAddress server_address, std::string name);
    void initializeConnectorCallbacks();
    void newConnection(int socket_fd);
    void connectionError(int error_number);
    void removeConnection(const TcpConnectionPtr& connection);
    void scheduleReconnectInLoop();
    void cancelReconnectInLoop();
    void resetReconnectStateInLoop();

    EventLoop* loop_;
    InetAddress server_address_;
    std::string name_;
    std::shared_ptr<Connector> connector_;
    std::atomic_bool connect_requested_{false};

    mutable std::mutex mutex_;
    TcpConnectionPtr connection_;

    ReconnectOptions reconnect_options_;
    std::chrono::milliseconds next_reconnect_delay_{100};
    TimerId reconnect_timer_;
    bool reconnect_scheduled_{false};
    std::atomic_size_t reconnect_attempts_{0};

    ConnectionCallback connection_callback_;
    MessageCallback message_callback_;
    WriteCompleteCallback write_complete_callback_;
    ReconnectCallback reconnect_callback_;
};

}  // namespace mmrpc::net
