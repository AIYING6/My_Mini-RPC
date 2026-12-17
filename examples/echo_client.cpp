#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>
#include <system_error>

namespace {

class FileDescriptor {
  public:
    explicit FileDescriptor(int fd) : fd_(fd) {}
    ~FileDescriptor() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }
    FileDescriptor(const FileDescriptor&) = delete;
    FileDescriptor& operator=(const FileDescriptor&) = delete;
    [[nodiscard]] int get() const noexcept { return fd_; }

  private:
    int fd_;
};

void sendAll(int fd, const std::string& message) {
    std::size_t sent = 0;
    while (sent < message.size()) {
        const ssize_t count = ::send(fd, message.data() + sent, message.size() - sent, MSG_NOSIGNAL);
        if (count < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw std::system_error(errno, std::generic_category(), "send failed");
        }
        sent += static_cast<std::size_t>(count);
    }
}

std::string receiveExactly(int fd, std::size_t expected_size) {
    std::string result(expected_size, '\0');
    std::size_t received = 0;
    while (received < expected_size) {
        const ssize_t count = ::recv(fd, result.data() + received, expected_size - received, 0);
        if (count == 0) {
            throw std::runtime_error("server closed the connection before the full echo");
        }
        if (count < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw std::system_error(errno, std::generic_category(), "recv failed");
        }
        received += static_cast<std::size_t>(count);
    }
    return result;
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc < 4) {
        std::cerr << "Usage: " << argv[0] << " <server-ip> <port> <message>\n";
        return EXIT_FAILURE;
    }

    try {
        const std::string ip = argv[1];
        const int parsed_port = std::stoi(argv[2]);
        if (parsed_port <= 0 || parsed_port > 65535) {
            throw std::invalid_argument("port must be between 1 and 65535");
        }
        const auto port = static_cast<std::uint16_t>(parsed_port);
        const std::string message = argv[3];

        const int raw_fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, IPPROTO_TCP);
        if (raw_fd < 0) {
            throw std::system_error(errno, std::generic_category(), "socket creation failed");
        }
        FileDescriptor socket_fd(raw_fd);

        sockaddr_in server_address{};
        server_address.sin_family = AF_INET;
        server_address.sin_port = htons(port);
        if (::inet_pton(AF_INET, ip.c_str(), &server_address.sin_addr) != 1) {
            throw std::invalid_argument("invalid IPv4 address: " + ip);
        }

        if (::connect(socket_fd.get(), reinterpret_cast<sockaddr*>(&server_address),
                      sizeof(server_address)) < 0) {
            throw std::system_error(errno, std::generic_category(), "connect failed");
        }

        sendAll(socket_fd.get(), message);
        const std::string response = receiveExactly(socket_fd.get(), message.size());
        std::cout << "server echo: " << response << std::endl;
        return response == message ? EXIT_SUCCESS : EXIT_FAILURE;
    } catch (const std::exception& exception) {
        std::cerr << "echo client failed: " << exception.what() << std::endl;
        return EXIT_FAILURE;
    }
}
