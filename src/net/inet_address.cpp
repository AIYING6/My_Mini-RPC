#include "mmrpc/net/inet_address.h"

#include <arpa/inet.h>

#include <array>
#include <stdexcept>
#include <utility>

namespace mmrpc::net {

InetAddress::InetAddress(std::uint16_t port, bool loopback_only) {
    address_.sin_family = AF_INET;
    address_.sin_addr.s_addr =
        htonl(loopback_only ? INADDR_LOOPBACK : INADDR_ANY);
    address_.sin_port = htons(port);
}

InetAddress::InetAddress(std::string ip, std::uint16_t port) {
    address_.sin_family = AF_INET;
    address_.sin_port = htons(port);
    if (::inet_pton(AF_INET, ip.c_str(), &address_.sin_addr) != 1) {
        throw std::invalid_argument("Invalid IPv4 address: " + ip);
    }
}

std::string InetAddress::toIp() const {
    std::array<char, INET_ADDRSTRLEN> buffer{};
    const char* result = ::inet_ntop(AF_INET, &address_.sin_addr, buffer.data(), buffer.size());
    if (result == nullptr) {
        return "<invalid-ip>";
    }
    return result;
}

std::string InetAddress::toIpPort() const {
    return toIp() + ":" + std::to_string(port());
}

std::uint16_t InetAddress::port() const noexcept { return ntohs(address_.sin_port); }

}  // namespace mmrpc::net
