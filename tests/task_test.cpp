#include <cstdlib>
#include <stdexcept>

#include "mmrpc/coroutine/task.h"
#include "test_support.h"

namespace {

mmrpc::coroutine::Task<int> lazyValue(bool& started) {
    started = true;
    co_return 21;
}

mmrpc::coroutine::Task<int> nestedValue(bool& started) {
    const int value = co_await lazyValue(started);
    co_return value * 2;
}

mmrpc::coroutine::Task<void> voidTask(int& value) {
    value = 7;
    co_return;
}

mmrpc::coroutine::Task<int> failingTask() {
    throw std::runtime_error("task-error");
    co_return 0;
}

}  // namespace

int main() {
    bool started = false;
    auto task = nestedValue(started);
    MMRPC_CHECK(!started);
    MMRPC_CHECK(mmrpc::coroutine::syncWait(std::move(task)) == 42);
    MMRPC_CHECK(started);

    int value = 0;
    mmrpc::coroutine::syncWait(voidTask(value));
    MMRPC_CHECK(value == 7);

    bool caught = false;
    try {
        (void)mmrpc::coroutine::syncWait(failingTask());
    } catch (const std::runtime_error&) {
        caught = true;
    }
    MMRPC_CHECK(caught);
    return EXIT_SUCCESS;
}
