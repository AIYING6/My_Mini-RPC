#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <string>

#include "mmrpc/net/buffer.h"
#include "mmrpc/net/socket.h"
#include "test_support.h"

int main() {
    mmrpc::net::Buffer buffer(8);
    MMRPC_CHECK(buffer.readableBytes() == 0);

    buffer.append("hello");
    MMRPC_CHECK(buffer.readableBytes() == 5);
    MMRPC_CHECK(buffer.retrieveAsString(2) == "he");
    MMRPC_CHECK(buffer.readableBytes() == 3);

    buffer.append("-mmrpc-long-message");
    MMRPC_CHECK(buffer.retrieveAllAsString() == "llo-mmrpc-long-message");
    MMRPC_CHECK(buffer.readableBytes() == 0);

    const std::uint32_t header = 0x01020304U;
    buffer.append("body");
    buffer.prepend(&header, sizeof(header));
    MMRPC_CHECK(buffer.readableBytes() == sizeof(header) + 4);
    buffer.retrieve(sizeof(header));
    MMRPC_CHECK(    buffer.retrieveAllAsString() == "body");

    // Regression: writing to a socket whose peer already closed must report
    // EPIPE instead of raising SIGPIPE and killing the process (found by
    // mmrpc_pool_bench under reconnect load).
    int fds[2] = {-1, -1};
    MMRPC_CHECK(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
    MMRPC_CHECK(::close(fds[1]) == 0);
    buffer.append("to-closed-peer");
    int saved_errno = 0;
    MMRPC_CHECK(buffer.writeFd(fds[0], &saved_errno) == -1);
    MMRPC_CHECK(saved_errno == EPIPE);
    errno = 0;
    MMRPC_CHECK(mmrpc::net::sendNoSigPipe(fds[0], "x", 1) == -1);
    MMRPC_CHECK(errno == EPIPE);
    MMRPC_CHECK(::close(fds[0]) == 0);

    return EXIT_SUCCESS;
}
