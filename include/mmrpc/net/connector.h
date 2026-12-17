#pragma once

#include <functional>
#include <memory>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/net/inet_address.h"

namespace mmrpc::net {

class Channel;
class EventLoop;

/**
 * @brief 在 EventLoop 中完成一次非阻塞 TCP connect。
 *
 *   非阻塞 connect、EINPROGRESS、POLLOUT、SO_ERROR、Channel 生命周期。
 */
class Connector final : private base::NonCopyable,
                        public std::enable_shared_from_this<Connector> {
  public:
    using NewConnectionCallback = std::function<void(int socket_fd)>;
    using ErrorCallback = std::function<void(int error_number)>;

    Connector(EventLoop* loop, InetAddress server_address);
    ~Connector();

    void setNewConnectionCallback(NewConnectionCallback callback) {
        new_connection_callback_ = std::move(callback);
    }
    void setErrorCallback(ErrorCallback callback) { error_callback_ = std::move(callback); }

    void start();
    void stopAndWait();

    [[nodiscard]] const InetAddress& serverAddress() const noexcept { return server_address_; }

  private:
    enum class State { kDisconnected, kConnecting, kConnected };

    void startInLoop();
    void connectSocket();
    void connecting(int socket_fd);
    void handleWrite();
    void handleError();
    void stopInLoop();
    void cleanupChannelAndSocket();
    [[nodiscard]] int socketError() const;

    EventLoop* loop_;
    InetAddress server_address_;
    State state_{State::kDisconnected};
    int socket_fd_{-1};
    std::shared_ptr<Channel> channel_;
    NewConnectionCallback new_connection_callback_;
    ErrorCallback error_callback_;
};

}  // namespace mmrpc::net
