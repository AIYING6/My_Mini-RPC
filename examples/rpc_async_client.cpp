#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>

#include "mmrpc/base/result.h"
#include "mmrpc/coroutine/task.h"
#include "mmrpc/net/event_loop_thread.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/rpc/rpc_channel.h"

namespace {

std::uint16_t parsePort(int argc, char* argv[]) {
    if (argc < 3) {
        return 18894;
    }
    const int port = std::stoi(argv[2]);
    if (port <= 0 || port > 65535) {
        throw std::invalid_argument("port must be between 1 and 65535");
    }
    return static_cast<std::uint16_t>(port);
}

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

mmrpc::coroutine::Task<mmrpc::base::Result<mmrpc::rpc::RpcResponse>>
coroutineEcho(const std::shared_ptr<mmrpc::rpc::RpcChannel>& channel) {
    auto response = co_await channel->coCall("AsyncService", "Echo", "coroutine",
                                             std::chrono::seconds(1));
    co_return response;
}

}  // namespace

int main(int argc, char* argv[]) {
    try {
        const std::string ip = argc >= 2 ? argv[1] : "127.0.0.1";
        const std::uint16_t port = parsePort(argc, argv);

        mmrpc::net::EventLoopThread io_thread({}, "rpc-async-client-io");
        auto* io_loop = io_thread.startLoop();
        auto channel = mmrpc::rpc::RpcChannel::create(
            io_loop, mmrpc::net::InetAddress(ip, port), "AsyncRpcChannel");
        channel->connect();
        require(channel->waitUntilConnected(std::chrono::seconds(2)),
                "async client timed out waiting for the connection");

        std::mutex callback_mutex;
        std::condition_variable callback_condition;
        std::optional<mmrpc::base::Result<mmrpc::rpc::RpcResponse>> callback_result;
        std::thread::id callback_thread;

        (void)channel->callAsync(
            "AsyncService", "Echo", "callback", std::chrono::seconds(1),
            [&](mmrpc::base::Result<mmrpc::rpc::RpcResponse> result) {
                {
                    std::lock_guard lock(callback_mutex);
                    callback_thread = std::this_thread::get_id();
                    callback_result.emplace(std::move(result));
                }
                callback_condition.notify_one();
            });

        {
            std::unique_lock lock(callback_mutex);
            require(callback_condition.wait_for(lock, std::chrono::seconds(2), [&] {
                        return callback_result.has_value();
                    }),
                    "callback async call did not complete");
        }
        require(callback_result->ok(), "callback async Echo failed");
        require(callback_result->value().payload == "async:callback",
                "callback async Echo returned the wrong payload");
        require(callback_thread != std::this_thread::get_id(),
                "RPC callback must not run on the blocked main thread");
        std::cout << "callback async call succeeded: " << callback_result->value().payload << '\n';

        std::mutex cancel_mutex;
        std::condition_variable cancel_condition;
        std::optional<mmrpc::base::Result<mmrpc::rpc::RpcResponse>> cancel_result;
        auto cancel_handle = channel->callAsync(
            "AsyncService", "CooperativeSlow", "cancel-me", std::chrono::seconds(2),
            [&](mmrpc::base::Result<mmrpc::rpc::RpcResponse> result) {
                {
                    std::lock_guard lock(cancel_mutex);
                    cancel_result.emplace(std::move(result));
                }
                cancel_condition.notify_one();
            });
        require(cancel_handle.valid(), "cancel handle is invalid");
        std::this_thread::sleep_for(std::chrono::milliseconds(40));
        cancel_handle.cancel();
        {
            std::unique_lock lock(cancel_mutex);
            require(cancel_condition.wait_for(lock, std::chrono::seconds(2), [&] {
                        return cancel_result.has_value();
                    }),
                    "cancelled call did not complete");
        }
        require(!cancel_result->ok(), "cancelled call must not report success");
        require(cancel_result->status().code() ==
                    mmrpc::base::StatusCode::kCancelled,
                "cancelled call should return CANCELLED");
        std::cout << "explicit cancel succeeded: " << cancel_result->status().toString() << '\n';

        auto deadline_result = channel->call(
            "AsyncService", "CooperativeSlow", "deadline",
            std::chrono::milliseconds(50));
        require(!deadline_result.ok(), "deadline call must not succeed");
        require(deadline_result.status().code() ==
                    mmrpc::base::StatusCode::kDeadlineExceeded,
                "deadline call should return DEADLINE_EXCEEDED");
        std::cout << "EventLoop timer deadline fired: "
                  << deadline_result.status().toString() << '\n';

        auto coroutine_result =
            mmrpc::coroutine::syncWait(coroutineEcho(channel));
        require(coroutine_result.ok(), "coroutine Echo failed");
        require(coroutine_result.value().payload == "async:coroutine",
                "coroutine Echo returned the wrong payload");
        std::cout << "C++20 co_await call succeeded: "
                  << coroutine_result.value().payload << '\n';

        require(channel->pendingCallCount() == 0U,
                "PendingCallTable should be empty after async/cancel/coroutine calls");
        channel->disconnect();
        require(channel->waitUntilDisconnected(std::chrono::seconds(2)),
                "timed out waiting for the async RPC connection to close");
        channel.reset();

        std::cout << "My_Mini_RPC deadline/cancel/worker/coroutine demo succeeded."
                  << std::endl;
        return EXIT_SUCCESS;
    } catch (const std::exception& exception) {
        std::cerr << "async RPC client failed: " << exception.what() << '\n';
        return EXIT_FAILURE;
    }
}
