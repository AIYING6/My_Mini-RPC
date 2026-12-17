#pragma once

#include <netinet/in.h>

#include <cstdint>
#include <string>

namespace mmrpc::net {

/**
 * @brief 对 IPv4 地址和端口的轻量封装。
 *
 */
class InetAddress {
  public:
    explicit InetAddress(std::uint16_t port = 0, bool loopback_only = false);
    InetAddress(std::string ip, std::uint16_t port);
    explicit InetAddress(const sockaddr_in& address) : address_(address) {}

    [[nodiscard]] std::string toIp() const;
    [[nodiscard]] std::string toIpPort() const;
    [[nodiscard]] std::uint16_t port() const noexcept;

    [[nodiscard]] const sockaddr* sockaddrPtr() const noexcept {
        return reinterpret_cast<const sockaddr*>(&address_);
    }
    [[nodiscard]] socklen_t length() const noexcept { return sizeof(address_); }
    [[nodiscard]] const sockaddr_in& rawAddress() const noexcept { return address_; }

  private:
    sockaddr_in address_{};
};

}  // namespace mmrpc::net
