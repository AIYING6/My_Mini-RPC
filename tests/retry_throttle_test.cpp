// 重试/重连加固单测：
//   - applyJitter 的边界、确定性与区间分布；
//   - RetryThrottler 令牌账本与 RetryThrottleOptions 校验；
//   - RpcChannel 端到端：KickOnce 重试后成功计数、KickAlways 耗尽重试预算、
//     令牌桶低于阈值后拒绝重试、成功调用恢复令牌后可再次重试。
//
// 故障注入方式与 rpc_integration_test 一致：服务端 payload 上限 1024 字节，
// 返回 4096 字节响应触发 sendResponse 编码失败 -> 服务端 forceClose -> 客户端
// 看到传输层失败。

#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

#include "mmrpc/base/jitter.h"
#include "mmrpc/base/result.h"
#include "mmrpc/base/status.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/event_loop_thread.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/rpc/rpc_channel.h"
#include "mmrpc/rpc/rpc_codec.h"
#include "mmrpc/rpc/rpc_server.h"
#include "mmrpc/rpc/retry_throttler.h"
#include "test_support.h"

namespace {

using namespace std::chrono_literals;
using mmrpc::base::Result;
using mmrpc::base::Status;
using mmrpc::base::StatusCode;
using mmrpc::net::EventLoop;
using mmrpc::net::EventLoopThread;
using mmrpc::net::InetAddress;
using mmrpc::rpc::RpcCallOptions;
using mmrpc::rpc::RpcChannel;
using mmrpc::rpc::RpcRequestContext;
using mmrpc::rpc::RpcRetryOptions;
using mmrpc::rpc::RpcServer;
using mmrpc::rpc::RetryThrottleOptions;
using mmrpc::rpc::RetryThrottler;

constexpr std::uint16_t kPort = 18930;

// HoldFirst: the first invocation returns an oversized response so the server
// force-closes the connection (transport failure); later invocations block on
// the gate so a would-be duplicate retry on the same connection can be
// observed before the first retry responds.
struct HoldGate {
    std::mutex mutex;
    std::condition_variable cv;
    bool open{false};
    int active{0};
    std::atomic<int> attempts{0};

    ~HoldGate() {
        {
            std::lock_guard lock(mutex);
            open = true;
        }
        cv.notify_all();
    }
};

class Fixture {
  public:
    Fixture()
        : server_thread_(EventLoopThread::ThreadInitCallback{}, "throttle-server"),
          client_thread_(EventLoopThread::ThreadInitCallback{}, "throttle-client") {
        server_loop_ = server_thread_.startLoop();
        client_loop_ = client_thread_.startLoop();
        mmrpc::rpc::CodecLimits limits;
        limits.max_payload_length = 1024U;
        server_ = std::make_unique<RpcServer>(server_loop_, InetAddress(kPort),
                                              "ThrottleTestServer", limits);
        server_->setThreadCount(1);
        server_->setWorkerThreadCount(4);

        auto status = server_->registerMethod(
            "ThrottleTest", "Echo",
            [](std::string_view payload, const RpcRequestContext&) -> Result<std::string> {
                return "echo:" + std::string(payload);
            });
        if (!status.ok()) {
            throw std::runtime_error("register Echo failed: " + status.message());
        }
        // 首次调用返回超限响应触发服务端 forceClose，之后正常返回。
        auto kick_once_calls = std::make_shared<std::atomic<int>>(0);
        kick_once_calls_ = kick_once_calls;
        status = server_->registerMethod(
            "ThrottleTest", "KickOnce",
            [kick_once_calls](std::string_view, const RpcRequestContext&) -> Result<std::string> {
                if (kick_once_calls->fetch_add(1) == 0) {
                    return std::string(4096U, 'x');
                }
                return std::string("ok");
            });
        if (!status.ok()) {
            throw std::runtime_error("register KickOnce failed: " + status.message());
        }
        auto kick_always_calls = std::make_shared<std::atomic<int>>(0);
        kick_always_calls_ = kick_always_calls;
        status = server_->registerMethod(
            "ThrottleTest", "KickAlways",
            [kick_always_calls](std::string_view, const RpcRequestContext&) -> Result<std::string> {
                kick_always_calls->fetch_add(1);
                return std::string(4096U, 'x');
            });
        if (!status.ok()) {
            throw std::runtime_error("register KickAlways failed: " + status.message());
        }
        auto hold_gate = std::make_shared<HoldGate>();
        hold_gate_ = hold_gate;
        status = server_->registerMethod(
            "ThrottleTest", "HoldFirst",
            [hold_gate](std::string_view, const RpcRequestContext&) -> Result<std::string> {
                if (hold_gate->attempts.fetch_add(1) == 0) {
                    return std::string(4096U, 'x');
                }
                std::unique_lock lock(hold_gate->mutex);
                ++hold_gate->active;
                hold_gate->cv.notify_all();
                (void)hold_gate->cv.wait_for(lock, 5s, [&] { return hold_gate->open; });
                --hold_gate->active;
                return std::string("recovered");
            });
        if (!status.ok()) {
            throw std::runtime_error("register HoldFirst failed: " + status.message());
        }

        std::latch started{1};
        server_loop_->queueInLoop([this, &started] {
            server_->start();
            started.count_down();
        });
        started.wait();
    }

    ~Fixture() {
        if (server_) {
            auto to_destroy = std::move(server_);
            std::latch destroyed{1};
            server_loop_->queueInLoop([&to_destroy, &destroyed] {
                to_destroy.reset();
                destroyed.count_down();
            });
            destroyed.wait();
        }
    }

    Fixture(const Fixture&) = delete;
    Fixture& operator=(const Fixture&) = delete;

    [[nodiscard]] EventLoop& clientLoop() { return *client_loop_; }
    [[nodiscard]] const std::shared_ptr<HoldGate>& holdGate() const { return hold_gate_; }

  private:
    EventLoopThread server_thread_;
    EventLoopThread client_thread_;
    EventLoop* server_loop_{nullptr};
    EventLoop* client_loop_{nullptr};
    std::unique_ptr<RpcServer> server_;
    std::shared_ptr<std::atomic<int>> kick_once_calls_;
    std::shared_ptr<std::atomic<int>> kick_always_calls_;
    std::shared_ptr<HoldGate> hold_gate_;
};

Fixture& fixture() {
    static Fixture instance;
    return instance;
}

}  // namespace

MMRPC_TEST_CASE("applyJitter bounds, determinism and option validation") {
    using mmrpc::base::applyJitter;

    MMRPC_TEST_EXPECT_EQ(applyJitter(100ms, 0.0), 100ms);
    MMRPC_TEST_EXPECT_EQ(applyJitter(0ms, 0.5), 0ms);

    std::set<long long> distinct;
    for (int sample = 0; sample < 200; ++sample) {
        const auto jittered = applyJitter(100ms, 0.2);
        MMRPC_TEST_EXPECT_TRUE(jittered >= 80ms);
        MMRPC_TEST_EXPECT_TRUE(jittered <= 120ms);
        distinct.insert(jittered.count());
    }
    // 200 个样本落在 41 个整数值上，全部相同的概率可以忽略。
    MMRPC_TEST_EXPECT_TRUE(distinct.size() > 1U);

    // ratio 超过 1 时钳制到 1，且结果至少 1ms。
    for (int sample = 0; sample < 50; ++sample) {
        const auto jittered = applyJitter(10ms, 5.0);
        MMRPC_TEST_EXPECT_TRUE(jittered >= 1ms);
        MMRPC_TEST_EXPECT_TRUE(jittered <= 20ms);
    }

    RpcRetryOptions options;
    MMRPC_TEST_EXPECT_TRUE(RpcChannel::validateRetryOptions(options).ok());
    options.jitter_ratio = -0.1;
    MMRPC_TEST_EXPECT_FALSE(RpcChannel::validateRetryOptions(options).ok());
    options.jitter_ratio = 1.5;
    MMRPC_TEST_EXPECT_FALSE(RpcChannel::validateRetryOptions(options).ok());
    options.jitter_ratio = 0.0;
    MMRPC_TEST_EXPECT_TRUE(RpcChannel::validateRetryOptions(options).ok());
    options.jitter_ratio = 1.0;
    MMRPC_TEST_EXPECT_TRUE(RpcChannel::validateRetryOptions(options).ok());
}

MMRPC_TEST_CASE("retry throttler token accounting and option validation") {
    const auto near = [](double lhs, double rhs) { return std::fabs(lhs - rhs) < 1e-9; };
    RetryThrottler throttler(10.0, 0.1);
    MMRPC_TEST_EXPECT_EQ(throttler.maxTokens(), 10.0);
    MMRPC_TEST_EXPECT_TRUE(near(throttler.tokens(), 10.0));
    MMRPC_TEST_EXPECT_TRUE(throttler.retriesAllowed());

    for (int failure = 0; failure < 4; ++failure) {
        MMRPC_TEST_EXPECT_TRUE(throttler.recordFailure());
    }
    MMRPC_TEST_EXPECT_TRUE(near(throttler.tokens(), 6.0));
    // 第 5 次失败后 tokens == 5 == max/2，阈值要求严格大于，因此不再允许重试。
    MMRPC_TEST_EXPECT_FALSE(throttler.recordFailure());
    MMRPC_TEST_EXPECT_TRUE(near(throttler.tokens(), 5.0));

    for (int success = 0; success < 10; ++success) {
        throttler.recordSuccess();
    }
    MMRPC_TEST_EXPECT_TRUE(near(throttler.tokens(), 6.0));
    MMRPC_TEST_EXPECT_TRUE(throttler.retriesAllowed());
    for (int success = 0; success < 100; ++success) {
        throttler.recordSuccess();
    }
    MMRPC_TEST_EXPECT_TRUE(near(throttler.tokens(), 10.0));

    throttler.reset();
    MMRPC_TEST_EXPECT_TRUE(near(throttler.tokens(), 10.0));

    RetryThrottleOptions options;
    MMRPC_TEST_EXPECT_TRUE(mmrpc::rpc::validateRetryThrottleOptions(options).ok());
    options.enabled = true;
    MMRPC_TEST_EXPECT_TRUE(mmrpc::rpc::validateRetryThrottleOptions(options).ok());
    options.max_tokens = 1.0;
    MMRPC_TEST_EXPECT_FALSE(mmrpc::rpc::validateRetryThrottleOptions(options).ok());
    options.max_tokens = 1001.0;
    MMRPC_TEST_EXPECT_FALSE(mmrpc::rpc::validateRetryThrottleOptions(options).ok());
    options.max_tokens = 10.0;
    options.token_ratio = 0.0;
    MMRPC_TEST_EXPECT_FALSE(mmrpc::rpc::validateRetryThrottleOptions(options).ok());
    options.token_ratio = 1.1;
    MMRPC_TEST_EXPECT_FALSE(mmrpc::rpc::validateRetryThrottleOptions(options).ok());
    options.token_ratio = 1.0;
    MMRPC_TEST_EXPECT_TRUE(mmrpc::rpc::validateRetryThrottleOptions(options).ok());
}

MMRPC_TEST_CASE("channel retry throttle blocks the storm, then recovers after successes") {
    auto channel = RpcChannel::create(&fixture().clientLoop(), InetAddress("127.0.0.1", kPort),
                                      "ThrottleChannel");
    // 重连延迟短于重试延迟，保证每次重试都发生在重连之后（仍可能因调度抖动落空，
    // 但计数断言不依赖 handler 是否执行）。重连自带 ±20% 抖动，重试 jitter 显式关掉。
    channel->setReconnectBackoff(10ms, 10ms, 1.0);
    RpcRetryOptions retry;
    retry.max_attempts = 3;
    retry.initial_delay = 50ms;
    retry.maximum_delay = 50ms;
    retry.multiplier = 1.0;
    retry.jitter_ratio = 0.0;
    MMRPC_TEST_EXPECT_TRUE(channel->setRetryOptions(retry).ok());

    RetryThrottleOptions bad_throttle;
    bad_throttle.enabled = true;
    bad_throttle.max_tokens = 1.0;
    MMRPC_TEST_EXPECT_FALSE(channel->setRetryThrottling(bad_throttle).ok());
    MMRPC_TEST_EXPECT_EQ(channel->retryThrottledCount(), static_cast<std::size_t>(0));

    RetryThrottleOptions throttle;
    throttle.enabled = true;
    throttle.max_tokens = 10.0;
    throttle.token_ratio = 0.1;
    MMRPC_TEST_EXPECT_TRUE(channel->setRetryThrottling(throttle).ok());

    channel->connect();
    MMRPC_TEST_EXPECT_TRUE(channel->waitUntilConnected(5s));

    RpcCallOptions idempotent;
    idempotent.idempotent = true;

    // 1. KickOnce：首次传输失败 -> 退避重试 -> 第二次成功。
    auto kick_once = channel->call("ThrottleTest", "KickOnce", "", 5s, idempotent);
    MMRPC_TEST_EXPECT_TRUE(kick_once.ok());
    if (kick_once.ok()) {
        MMRPC_TEST_EXPECT_EQ(kick_once.value().payload, std::string("ok"));
    } else {
        std::cerr << "  KickOnce failed: " << kick_once.status().toString() << '\n';
    }
    MMRPC_TEST_EXPECT_EQ(channel->retryAttemptCount(), static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(channel->retrySuccessCount(), static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(channel->retryThrottledCount(), static_cast<std::size_t>(0));

    // 2. KickAlways：令牌 9.1 -> 8.1（重试）-> 7.1（重试）-> 6.1，预算 3 次尝试用尽。
    auto kick_a = channel->call("ThrottleTest", "KickAlways", "", 5s, idempotent);
    MMRPC_TEST_EXPECT_FALSE(kick_a.ok());
    if (!kick_a.ok()) {
        MMRPC_TEST_EXPECT_EQ(kick_a.status().code(), StatusCode::kUnavailable);
    }
    MMRPC_TEST_EXPECT_EQ(channel->retryAttemptCount(), static_cast<std::size_t>(3));
    MMRPC_TEST_EXPECT_EQ(channel->retryThrottledCount(), static_cast<std::size_t>(0));

    // 3. 令牌 6.1 -> 5.1（允许重试）-> 4.1 <= 5（低于阈值，拒绝第二次重试）。
    auto kick_b = channel->call("ThrottleTest", "KickAlways", "", 5s, idempotent);
    MMRPC_TEST_EXPECT_FALSE(kick_b.ok());
    if (!kick_b.ok()) {
        MMRPC_TEST_EXPECT_EQ(kick_b.status().code(), StatusCode::kUnavailable);
    }
    MMRPC_TEST_EXPECT_EQ(channel->retryAttemptCount(), static_cast<std::size_t>(4));
    MMRPC_TEST_EXPECT_EQ(channel->retryThrottledCount(), static_cast<std::size_t>(1));

    // 4. 20 次成功 Echo 恢复 2.0 个令牌（4.1 -> 6.1），重试重新被允许一次。
    for (int index = 0; index < 20; ++index) {
        auto echoed = channel->call("ThrottleTest", "Echo", "refill", 3s);
        MMRPC_TEST_EXPECT_TRUE(echoed.ok());
    }
    auto kick_c = channel->call("ThrottleTest", "KickAlways", "", 5s, idempotent);
    MMRPC_TEST_EXPECT_FALSE(kick_c.ok());
    MMRPC_TEST_EXPECT_EQ(channel->retryAttemptCount(), static_cast<std::size_t>(5));
    MMRPC_TEST_EXPECT_EQ(channel->retryThrottledCount(), static_cast<std::size_t>(2));
    MMRPC_TEST_EXPECT_EQ(channel->retrySuccessCount(), static_cast<std::size_t>(1));

    channel->disconnect();
    MMRPC_TEST_EXPECT_TRUE(channel->waitUntilDisconnected(5s));
    channel.reset();
}

MMRPC_TEST_CASE("a connection close during retry backoff does not arm a second retry") {
    const auto& gate = fixture().holdGate();
    auto channel = RpcChannel::create(&fixture().clientLoop(), InetAddress("127.0.0.1", kPort),
                                      "BackoffOverlapChannel");
    channel->setReconnectBackoff(10ms, 10ms, 1.0);
    RpcRetryOptions retry;
    retry.max_attempts = 5;
    retry.initial_delay = 500ms;
    retry.maximum_delay = 500ms;
    retry.multiplier = 1.0;
    retry.jitter_ratio = 0.0;
    MMRPC_TEST_EXPECT_TRUE(channel->setRetryOptions(retry).ok());
    channel->connect();
    MMRPC_TEST_EXPECT_TRUE(channel->waitUntilConnected(5s));

    RpcCallOptions idempotent;
    idempotent.idempotent = true;
    std::optional<Result<mmrpc::rpc::RpcResponse>> call_a;
    std::thread a_caller([&] {
        call_a.emplace(channel->call("ThrottleTest", "HoldFirst", "a", 8s, idempotent));
    });

    // Wait until the first attempt failed and retry #1 is waiting in backoff.
    const auto wait_deadline = std::chrono::steady_clock::now() + 3s;
    while (channel->retryAttemptCount() < 1U &&
           std::chrono::steady_clock::now() < wait_deadline) {
        std::this_thread::sleep_for(5ms);
    }
    MMRPC_TEST_EXPECT_EQ(channel->retryAttemptCount(), static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_TRUE(channel->waitUntilConnected(2s));

    // Close the replacement connection with a non-idempotent KickAlways while
    // call A is still in retry backoff. Previously this second close armed a
    // second timer for A, sending the same request_id twice on one connection
    // and failing the idempotent call with PROTOCOL_ERROR.
    auto kick = channel->call("ThrottleTest", "KickAlways", "", 2s);
    MMRPC_TEST_EXPECT_FALSE(kick.ok());
    MMRPC_TEST_EXPECT_EQ(channel->retryAttemptCount(), static_cast<std::size_t>(1));

    // Retry #1 reaches HoldFirst and blocks on the gate.
    {
        std::unique_lock lock(gate->mutex);
        MMRPC_TEST_EXPECT_TRUE(gate->cv.wait_for(lock, 3s, [&] { return gate->active > 0; }));
    }
    // Give a spurious second timer (in the buggy version) time to fire.
    std::this_thread::sleep_for(200ms);
    {
        std::lock_guard lock(gate->mutex);
        gate->open = true;
    }
    gate->cv.notify_all();
    a_caller.join();

    MMRPC_TEST_EXPECT_TRUE(call_a.has_value() && call_a->ok());
    if (call_a.has_value() && call_a->ok()) {
        MMRPC_TEST_EXPECT_EQ(call_a->value().payload, std::string("recovered"));
    } else if (call_a.has_value()) {
        std::cerr << "  HoldFirst call failed: " << call_a->status().toString() << '\n';
    }
    MMRPC_TEST_EXPECT_EQ(channel->retryAttemptCount(), static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(gate->attempts.load(), 2);

    channel->disconnect();
    MMRPC_TEST_EXPECT_TRUE(channel->waitUntilDisconnected(5s));
    channel.reset();
}

MMRPC_TEST_MAIN()
