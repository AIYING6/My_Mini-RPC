#include <cstdlib>
#include <thread>

#include "mmrpc/base/cancellation.h"
#include "test_support.h"

int main() {
    mmrpc::base::CancellationSource source;
    const auto token = source.token();
    MMRPC_CHECK(!token.isCancellationRequested());
    MMRPC_CHECK(source.requestCancellation());
    MMRPC_CHECK(token.isCancellationRequested());
    MMRPC_CHECK(!source.requestCancellation());

    mmrpc::base::CancellationSource cross_thread_source;
    const auto cross_thread_token = cross_thread_source.token();
    std::thread requester([&cross_thread_source] {
        (void)cross_thread_source.requestCancellation();
    });
    requester.join();
    MMRPC_CHECK(cross_thread_token.isCancellationRequested());
    return EXIT_SUCCESS;
}
