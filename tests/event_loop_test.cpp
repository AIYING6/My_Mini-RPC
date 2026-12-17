#include <atomic>
#include <chrono>
#include <cstdlib>
#include <thread>

#include "mmrpc/net/event_loop.h"
#include "test_support.h"

int main() {
    using namespace std::chrono_literals;

    mmrpc::net::EventLoop loop;
    std::atomic_bool cross_thread_task_ran{false};
    std::atomic_bool timer_ran{false};

    std::thread worker([&loop, &cross_thread_task_ran] {
        std::this_thread::sleep_for(20ms);
        loop.queueInLoop([&cross_thread_task_ran] { cross_thread_task_ran.store(true); });
    });

    loop.runAfter(80ms, [&loop, &timer_ran] {
        timer_ran.store(true);
        loop.quit();
    });
    loop.loop();
    worker.join();

    MMRPC_CHECK(cross_thread_task_ran.load());
    MMRPC_CHECK(timer_ran.load());
    return EXIT_SUCCESS;
}
