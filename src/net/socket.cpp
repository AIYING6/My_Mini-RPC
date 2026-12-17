#include "mmrpc/net/socket.h"

#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <system_error>

namespace mmrpc::net {

ssize_t sendNoSigPipe(int fd, const void* data, std::size_t length) noexcept {
    return ::send(fd, data, length, MSG_NOSIGNAL);
}

namespace {

void setSocketOption(int fd, int level, int option, bool enabled) {
    const int value = enabled ? 1 : 0;
    if (::setsockopt(fd, level, option, &value, static_cast<socklen_t>(sizeof(value))) < 0) {
        throw std::system_error(errno, std::generic_category(), "setsockopt failed");
    }
}

}  // namespace

Socket::~Socket() {
    close();
}

void Socket::close() {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

int Socket::createNonblocking() {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, IPPROTO_TCP);
    if (fd < 0) {
        throw std::system_error(errno, std::generic_category(), "Failed to create non-blocking socket");
    }
    return fd;
}

void Socket::bindAddress(const InetAddress& local_address) const {
    if (::bind(fd_, local_address.sockaddrPtr(), local_address.length()) < 0) {
        throw std::system_error(errno, std::generic_category(), "bind failed");
    }
}

void Socket::listen() const {
    if (::listen(fd_, SOMAXCONN) < 0) {
        throw std::system_error(errno, std::generic_category(), "listen failed");
    }
}

int Socket::accept(InetAddress* peer_address) const {
    sockaddr_in address{};
    socklen_t length = sizeof(address);
    const int connection_fd =
        ::accept4(fd_, reinterpret_cast<sockaddr*>(&address), &length, SOCK_NONBLOCK | SOCK_CLOEXEC);
    if (connection_fd >= 0 && peer_address != nullptr) {
        *peer_address = InetAddress(address);
    }
    return connection_fd;
}

void Socket::shutdownWrite() const {
    if (::shutdown(fd_, SHUT_WR) < 0 && errno != ENOTCONN) {
        throw std::system_error(errno, std::generic_category(), "shutdown(SHUT_WR) failed");
    }
}

void Socket::setTcpNoDelay(bool enabled) const {
    setSocketOption(fd_, IPPROTO_TCP, TCP_NODELAY, enabled);
}

void Socket::setReuseAddress(bool enabled) const {
    setSocketOption(fd_, SOL_SOCKET, SO_REUSEADDR, enabled);
}

void Socket::setReusePort(bool enabled) const {
#ifdef SO_REUSEPORT
    setSocketOption(fd_, SOL_SOCKET, SO_REUSEPORT, enabled);
#else
    (void)enabled;
#endif
}

void Socket::setKeepAlive(bool enabled) const {
    setSocketOption(fd_, SOL_SOCKET, SO_KEEPALIVE, enabled);
}

}  // namespace mmrpc::net
