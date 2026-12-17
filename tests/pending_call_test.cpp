#include <chrono>
#include <cstdlib>
#include <latch>
#include <memory>
#include <thread>

#include "mmrpc/base/status.h"
#include "mmrpc/rpc/pending_call.h"
#include "test_support.h"

int main() {
    using mmrpc::base::Status;
    using mmrpc::base::StatusCode;
    using mmrpc::rpc::PendingCall;
    using mmrpc::rpc::PendingCallTable;
    using mmrpc::rpc::RpcResponse;

    for (std::uint64_t request_id = 1; request_id <= 500U; ++request_id) {
        PendingCallTable table;
        auto call = std::make_shared<PendingCall>(request_id);
        MMRPC_CHECK(table.insert(call).ok());

        std::latch start_line(3);
        bool response_won = false;
        bool timeout_won = false;

        std::thread response_thread([&] {
            start_line.arrive_and_wait();
            auto taken = table.take(request_id);
            if (taken) {
                RpcResponse response;
                response.payload = "ok";
                response_won = taken->tryComplete(std::move(response));
            }
        });
        std::thread timeout_thread([&] {
            start_line.arrive_and_wait();
            if (table.eraseIfSame(request_id, call)) {
                timeout_won = call->tryComplete(
                    Status(StatusCode::kDeadlineExceeded, "timeout"));
            }
        });
        start_line.arrive_and_wait();
        response_thread.join();
        timeout_thread.join();

        MMRPC_CHECK(response_won != timeout_won);
        MMRPC_CHECK(call->completed());
        MMRPC_CHECK(table.size() == 0U);
        MMRPC_CHECK(call->waitUntil(std::chrono::steady_clock::now()));
    }


    int callback_count = 0;
    bool callback_result_ok = false;
    auto callback_call = std::make_shared<PendingCall>(2001, [&](auto result) {
        ++callback_count;
        callback_result_ok = result.ok();
    });
    RpcResponse callback_response;
    callback_response.payload = "callback";
    MMRPC_CHECK(callback_call->tryComplete(callback_response));
    MMRPC_CHECK(!callback_call->tryComplete(
        Status(StatusCode::kCancelled, "late completion")));
    MMRPC_CHECK(callback_count == 1);
    MMRPC_CHECK(callback_result_ok);

    PendingCallTable fail_table;
    auto first = std::make_shared<PendingCall>(1001);
    auto second = std::make_shared<PendingCall>(1002);
    MMRPC_CHECK(fail_table.insert(first).ok());
    MMRPC_CHECK(fail_table.insert(second).ok());
    fail_table.failAll(Status(StatusCode::kUnavailable, "connection closed"));
    MMRPC_CHECK(fail_table.size() == 0U);
    MMRPC_CHECK(!first->result().ok());
    MMRPC_CHECK(!second->result().ok());
    return EXIT_SUCCESS;
}
