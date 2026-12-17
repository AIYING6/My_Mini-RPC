#pragma once

#include <sys/types.h>

#include <cstddef>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/net/inet_address.h"

namespace mmrpc::net {

/**
 * @brief 向 fd 写入数据，但绝不因对端已关闭而触发 SIGPIPE。
 *
 * 使用 MSG_NOSIGNAL，把对端关闭/重置转换成 -1 + errno == EPIPE/ECONNRESET，
 * 而不是让进程被 SIGPIPE 终止。所有 socket 写路径都必须经过这里。
 */
[[nodiscard]] ssize_t sendNoSigPipe(int fd, const void* data, std::size_t length) noexcept;

/**
 * @brief 使用 RAII 管理一个 Socket 文件描述符。
 *
 * 对象销毁时自动 close，避免 fd 泄漏。
 */
class Socket final : private base::NonCopyable {
  public:
    explicit Socket(int fd) noexcept : fd_(fd) {}
    ~Socket();

    [[nodiscard]] int fd() const noexcept { return fd_; }

    // Explicitly close the descriptor and release ownership. Idempotent and
    // safe to call before the destructor: fd_ becomes -1 so ~Socket() will
    // not close twice. Used by Acceptor::stop() to close the listening
    // socket during a graceful drain without destroying the Acceptor.
    void close();

    void bindAddress(const InetAddress& local_address) const;
    void listen() const;
    [[nodiscard]] int accept(InetAddress* peer_address) const;
    void shutdownWrite() const;

    void setTcpNoDelay(bool enabled) const;
    void setReuseAddress(bool enabled) const;
    void setReusePort(bool enabled) const;
    void setKeepAlive(bool enabled) const;

    [[nodiscard]] static int createNonblocking();

  private:
    int fd_;
};

}  // namespace mmrpc::net
