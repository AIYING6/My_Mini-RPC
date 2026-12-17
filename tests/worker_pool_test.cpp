#include <atomic>
#include <chrono>
#include <cstdlib>
#include <latch>
#include <thread>

#include "mmrpc/base/status.h"
#include "mmrpc/base/worker_pool.h"
#include "test_support.h"

int main() {
    mmrpc::base::WorkerPool pool(1, 1, "worker-pool-test");
    MMRPC_CHECK(pool.start().ok());

    std::latch first_started(1);
    std::latch allow_first_finish(1);
    std::atomic_int completed{0};

    MMRPC_CHECK(pool.submit([&] {
        first_started.count_down();
        allow_first_finish.wait();
        completed.fetch_add(1);
    }).ok());
    first_started.wait();

    MMRPC_CHECK(pool.submit([&] { completed.fetch_add(1); }).ok());
    const auto overflow = pool.submit([] {});
    MMRPC_CHECK(!overflow.ok());
    MMRPC_CHECK(overflow.code() == mmrpc::base::StatusCode::kResourceExhausted);

    allow_first_finish.count_down();
    pool.stop();
    MMRPC_CHECK(completed.load() == 2);
    MMRPC_CHECK(!pool.running());
    return EXIT_SUCCESS;
}
