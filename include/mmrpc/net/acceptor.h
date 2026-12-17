#pragma once

#include <functional>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/net/channel.h"
#include "mmrpc/net/socket.h"

namespace mmrpc::net {

class EventLoop;

class Acceptor final : private base::NonCopyable {
  public:
    using NewConnectionCallback = std::function<void(int socket_fd, const InetAddress&)>;

    Acceptor(EventLoop* loop, const InetAddress& listen_address, bool reuse_port);
    ~Acceptor();

    void setNewConnectionCallback(NewConnectionCallback callback) {
        new_connection_callback_ = std::move(callback);
    }

    [[nodiscard]] bool listening() const noexcept { return listening_; }
    void listen();

    // Stop accepting and close the listening socket. Existing connections are
    // untouched: they live in TcpServer, not here. After stop(), the kernel
    // refuses new SYNs with ECONNREFUSED instead of letting them complete a
    // TCP handshake only to be rejected at the application layer — which is
    // what a graceful drain needs so load balancers fail over immediately.
    // Idempotent; must be called in the loop thread.
    void stop();

  private:
    void handleRead();

    EventLoop* loop_;
    Socket accept_socket_;
    Channel accept_channel_;
    NewConnectionCallback new_connection_callback_;
    bool listening_{false};
    int idle_fd_;
};

}  // namespace mmrpc::net
