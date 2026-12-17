// RpcConnectionPool 进程内测试：真实 RpcServer + RpcConnectionPool over 127.0.0.1。
//
// 覆盖：
//   - create() 对 loop / Endpoint 字段的参数校验；
//   - 在池 EventLoop 线程调用同步 call() 被拒绝（INVALID_ARGUMENT）而不是死锁；
//   - 未 start() 时 call() 返回 UNAVAILABLE、waitUntilReady() 返回 false；
//   - start() 预热 min_connections，正常调用与 stats() 计数回落；
//   - least-in-flight 选择：满载连接被跳过，调用落到空闲连接；
//   - 按需扩容：在途占满后新建连接到 max_connections，释放后不再继续扩；
//   - 有界等待队列满时返回 RESOURCE_EXHAUSTED；
//   - 等待超时返回 DEADLINE_EXCEEDED（区别于 channel 自身 deadline）；
//   - stop() 唤醒等待者（UNAVAILABLE）并拒绝后续新调用；
//   - 槽位连续传输失败达到阈值后剔除并补建，同时 stats() 指标正确计数。
//
// 线程模型与 rpc_integration_test.cpp 相同：
//   主线程做同步 call()/断言；server_loop_thread_ 跑 RpcServer；
//   client_loop_thread_ 跑池内所有 RpcChannel。

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include "mmrpc/base/result.h"
#include "mmrpc/base/status.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/event_loop_thread.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/rpc/connection_pool.h"
#include "mmrpc/rpc/endpoint.h"
#include "mmrpc/rpc/rpc_codec.h"
#include "mmrpc/rpc/rpc_server.h"
#include "test_support.h"

namespace {

using namespace std::chrono_literals;
using mmrpc::base::Result;
using mmrpc::base::Status;
using mmrpc::base::StatusCode;
using mmrpc::net::EventLoop;
using mmrpc::net::EventLoopThread;
using mmrpc::net::InetAddress;
using mmrpc::rpc::Endpoint;
using mmrpc::rpc::RpcConnectionPool;
using mmrpc::rpc::RpcRequestContext;
using mmrpc::rpc::RpcResponse;
using mmrpc::rpc::RpcServer;

constexpr std::uint16_t kPort = 18923;

// Hold handler 的阻塞闸门：测试用它在服务端占住一个 worker 和一条连接。
// 10s 上限只是防止测试失败时把 worker 永久挂住。
struct HoldGate {
    std::mutex mutex;
    std::condition_variable condition;
    int entered{0};
    int active{0};
    bool opened{false};

    // 客户端调用返回不代表服务端 handler 已退出（例如 stop() 抢先关闭连接时），
    // 栈上的 gate 必须先等 handler 真正离开 wait_for，否则下一个用例复用栈内存
    // 会与 handler 形成数据竞争（TSan 可复现）。
    ~HoldGate() {
        (void)waitUntilExited();
    }

    void enterAndWait() {
        std::unique_lock lock(mutex);
        ++entered;
        ++active;
        condition.notify_all();
        (void)condition.wait_for(lock, 10s, [this] { return opened; });
        --active;
        condition.notify_all();
    }

    [[nodiscard]] bool waitUntilEntered() {
        std::unique_lock lock(mutex);
        return condition.wait_for(lock, 5s, [this] { return entered >= 1; });
    }

    [[nodiscard]] bool waitUntilExited() {
        std::unique_lock lock(mutex);
        return condition.wait_for(lock, 5s, [this] { return active == 0; });
    }

    void open() {
        {
            std::lock_guard lock(mutex);
            opened = true;
        }
        condition.notify_all();
    }
};

bool portAvailable(std::uint16_t port) {
    const int probe = ::socket(AF_INET, SOCK_STREAM, 0);
    if (probe < 0) {
        return false;
    }
    int reuse = 1;
    (void)::setsockopt(probe, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
    address.sin_port = ::htons(port);
    const int bound = ::bind(probe, reinterpret_cast<sockaddr*>(&address), sizeof(address));
    ::close(probe);
    return bound == 0;
}

// 一个进程内共用的 RpcServer；每个测试用例按需创建/销毁自己的 pool。
//
// 析构顺序：~RpcServer 必须在 server_loop_ 线程执行（TcpServer assert），
// 所以成员析构在 Fixture 析构体之后由线程对象收尾；池对象都在各用例内先析构。
class Fixture {
  public:
    Fixture()
        : server_thread_(EventLoopThread::ThreadInitCallback{}, "pool-it-server"),
          client_thread_(EventLoopThread::ThreadInitCallback{}, "pool-it-client") {
        for (int attempt = 0; attempt < 30; ++attempt) {
            if (portAvailable(kPort)) {
                break;
            }
            std::this_thread::sleep_for(1s);
        }
        server_loop_ = server_thread_.startLoop();
        client_loop_ = client_thread_.startLoop();
        // 小响应上限 + Kick 返回超限 payload，用于触发服务端 forceClose 连接。
        mmrpc::rpc::CodecLimits server_limits;
        server_limits.max_payload_length = 1024U;
        server_ = std::make_unique<RpcServer>(server_loop_, InetAddress(kPort),
                                              "PoolTestServer", server_limits);
        server_->setThreadCount(1);
        // Hold 会占住 worker；其余用例可能同时有 Hold + Echo，给足 worker。
        server_->setWorkerThreadCount(8);
        registerMethods();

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

    void setGate(HoldGate* gate) {
        std::lock_guard lock(gate_mutex_);
        gate_ = gate;
    }

    [[nodiscard]] HoldGate* gate() {
        std::lock_guard lock(gate_mutex_);
        return gate_;
    }

    [[nodiscard]] static Endpoint makeEndpoint(std::size_t min_connections,
                                               std::size_t max_connections,
                                               std::size_t max_inflight,
                                               std::size_t max_waiting) {
        Endpoint endpoint;
        endpoint.id = "pool-test";
        endpoint.host = "127.0.0.1";
        endpoint.port = kPort;
        endpoint.min_connections = min_connections;
        endpoint.max_connections = max_connections;
        endpoint.max_inflight_per_connection = max_inflight;
        endpoint.max_waiting_requests = max_waiting;
        endpoint.connect_timeout = 2000ms;
        endpoint.retry_initial_delay = 50ms;
        endpoint.retry_maximum_delay = 500ms;
        return endpoint;
    }

  private:
    void registerMethods() {
        auto status = server_->registerMethod(
            "PoolService", "Echo",
            [](std::string_view payload, const RpcRequestContext&) -> Result<std::string> {
                return "echo:" + std::string(payload);
            });
        if (!status.ok()) {
            throw std::runtime_error("register Echo failed: " + status.message());
        }
        status = server_->registerMethod(
            "PoolService", "Hold",
            [this](std::string_view, const RpcRequestContext&) -> Result<std::string> {
                HoldGate* active = gate();
                if (active == nullptr) {
                    return Status(StatusCode::kInternal, "test HoldGate not set");
                }
                active->enterAndWait();
                return std::string("held");
            });
        if (!status.ok()) {
            throw std::runtime_error("register Hold failed: " + status.message());
        }
        status = server_->registerMethod(
            "PoolService", "Kick",
            [](std::string_view, const RpcRequestContext&) -> Result<std::string> {
                return std::string(4096U, 'x');
            });
        if (!status.ok()) {
            throw std::runtime_error("register Kick failed: " + status.message());
        }
    }

    EventLoopThread server_thread_;
    EventLoopThread client_thread_;
    EventLoop* server_loop_{nullptr};
    EventLoop* client_loop_{nullptr};
    std::unique_ptr<RpcServer> server_;

    std::mutex gate_mutex_;
    HoldGate* gate_{nullptr};
};

Fixture& fixture() {
    static Fixture instance;
    return instance;
}

std::shared_ptr<RpcConnectionPool> makePool(const Endpoint& endpoint) {
    auto created =
        RpcConnectionPool::create(&fixture().clientLoop(), endpoint, "PoolUnderTest");
    if (!created.ok()) {
        throw std::runtime_error("RpcConnectionPool::create failed: " +
                                 std::string(created.status().message()));
    }
    return created.value();
}

// 失败时打印状态码与消息，便于定位偶发竞态。
std::string describe(const std::optional<Result<RpcResponse>>& result) {
    if (!result.has_value()) {
        return "<no result>";
    }
    if (result->ok()) {
        return "OK";
    }
    return std::string(mmrpc::base::statusCodeName(result->status().code())) + " (" +
           result->status().message() + ")";
}

// 轮询 stats().waiting_requests，直到达到期望值或 2s 超时。
bool waitForWaitingRequests(const RpcConnectionPool& pool, std::size_t expected) {
    for (int attempt = 0; attempt < 400; ++attempt) {
        if (pool.stats().waiting_requests == expected) {
            return true;
        }
        std::this_thread::sleep_for(5ms);
    }
    return false;
}

// 轮询 stats().connected_count，直到达到期望值或 2s 超时。
bool waitForConnected(const RpcConnectionPool& pool, std::size_t expected) {
    for (int attempt = 0; attempt < 400; ++attempt) {
        if (pool.stats().connected_count == expected) {
            return true;
        }
        std::this_thread::sleep_for(5ms);
    }
    return false;
}

}  // namespace

MMRPC_TEST_CASE("create rejects null loop and invalid endpoint fields") {
    {
        auto created = RpcConnectionPool::create(
            nullptr, Fixture::makeEndpoint(1, 2, 4, 8), "NullOrLoop");
        MMRPC_TEST_EXPECT_FALSE(created.ok());
        MMRPC_TEST_EXPECT_EQ(created.status().code(), StatusCode::kInvalidArgument);
    }

    EventLoop* loop = &fixture().clientLoop();
    auto expect_invalid = [loop](Endpoint endpoint, const char* label) {
        auto created = RpcConnectionPool::create(loop, endpoint, label);
        MMRPC_TEST_EXPECT_FALSE(created.ok());
        if (!created.ok()) {
            MMRPC_TEST_EXPECT_EQ(created.status().code(), StatusCode::kInvalidArgument);
        }
    };

    {
        Endpoint endpoint = Fixture::makeEndpoint(1, 2, 4, 8);
        endpoint.id.clear();
        expect_invalid(endpoint, "empty-id");
    }
    {
        Endpoint endpoint = Fixture::makeEndpoint(1, 2, 4, 8);
        endpoint.host.clear();
        expect_invalid(endpoint, "empty-host");
    }
    {
        Endpoint endpoint = Fixture::makeEndpoint(1, 2, 4, 8);
        endpoint.port = 0;
        expect_invalid(endpoint, "zero-port");
    }
    {
        Endpoint endpoint = Fixture::makeEndpoint(1, 2, 4, 8);
        endpoint.min_connections = 0;
        expect_invalid(endpoint, "zero-min");
    }
    {
        Endpoint endpoint = Fixture::makeEndpoint(1, 2, 4, 8);
        endpoint.max_connections = 0;
        expect_invalid(endpoint, "zero-max");
    }
    {
        Endpoint endpoint = Fixture::makeEndpoint(2, 1, 4, 8);
        expect_invalid(endpoint, "max-below-min");
    }
    {
        Endpoint endpoint = Fixture::makeEndpoint(1, 2, 0, 8);
        expect_invalid(endpoint, "zero-inflight");
    }
    {
        Endpoint endpoint = Fixture::makeEndpoint(1, 2, 4, 0);
        expect_invalid(endpoint, "zero-waiting");
    }
    {
        Endpoint endpoint = Fixture::makeEndpoint(1, 2, 4, 8);
        endpoint.connect_timeout = 0ms;
        expect_invalid(endpoint, "zero-connect-timeout");
    }
    {
        Endpoint endpoint = Fixture::makeEndpoint(1, 2, 4, 8);
        endpoint.max_slot_failures = 0;
        expect_invalid(endpoint, "zero-max-slot-failures");
    }
}

MMRPC_TEST_CASE("call from the pool EventLoop thread is rejected") {
    auto pool = makePool(Fixture::makeEndpoint(1, 2, 4, 8));
    // 注意：不调用 start()。isInLoopThread 检查发生在 acquire/started 检查之前，
    // 所以这里验证的是"在 loop 线程上不会进入阻塞等待"，返回 INVALID_ARGUMENT。
    StatusCode code{StatusCode::kOk};
    std::string message;
    std::latch done{1};
    EventLoop& loop = fixture().clientLoop();
    loop.queueInLoop([&pool, &code, &message, &done] {
        auto result = pool->call("PoolService", "Echo", "x", 1s);
        if (!result.ok()) {
            code = result.status().code();
            message = result.status().message();
        }
        done.count_down();
    });
    done.wait();
    MMRPC_TEST_EXPECT_EQ(code, StatusCode::kInvalidArgument);
    MMRPC_TEST_EXPECT_TRUE(message.find("EventLoop thread") != std::string::npos);
}

MMRPC_TEST_CASE("call before start returns UNAVAILABLE") {
    auto pool = makePool(Fixture::makeEndpoint(1, 2, 4, 8));
    MMRPC_TEST_EXPECT_FALSE(pool->waitUntilReady(50ms));
    auto result = pool->call("PoolService", "Echo", "x", 500ms);
    MMRPC_TEST_EXPECT_FALSE(result.ok());
    MMRPC_TEST_EXPECT_EQ(result.status().code(), StatusCode::kUnavailable);
}

MMRPC_TEST_CASE("start warms min_connections, serves calls and stops cleanly") {
    auto pool = makePool(Fixture::makeEndpoint(2, 4, 2, 8));
    MMRPC_TEST_EXPECT_TRUE(pool->start().ok());
    MMRPC_TEST_EXPECT_TRUE(pool->waitUntilReady(3s));

    auto stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.connection_count, static_cast<std::size_t>(2));
    MMRPC_TEST_EXPECT_EQ(stats.connected_count, static_cast<std::size_t>(2));
    MMRPC_TEST_EXPECT_EQ(stats.slots.size(), static_cast<std::size_t>(2));
    MMRPC_TEST_EXPECT_EQ(stats.total_in_flight, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_EQ(stats.waiting_requests, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_EQ(pool->endpoint().id, "pool-test");

    auto result = pool->call("PoolService", "Echo", "warm", 2s);
    MMRPC_TEST_EXPECT_TRUE(result.ok());
    if (result.ok()) {
        MMRPC_TEST_EXPECT_EQ(result.value().payload, "echo:warm");
        MMRPC_TEST_EXPECT_EQ(result.value().metadata.status_code, StatusCode::kOk);
    }
    stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.total_in_flight, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_EQ(stats.waiting_requests, static_cast<std::size_t>(0));

    pool->stop();
    auto after_stop = pool->call("PoolService", "Echo", "x", 1s);
    MMRPC_TEST_EXPECT_FALSE(after_stop.ok());
    MMRPC_TEST_EXPECT_EQ(after_stop.status().code(), StatusCode::kUnavailable);
}

MMRPC_TEST_CASE("least-in-flight selection avoids the busy connection") {
    HoldGate gate;
    fixture().setGate(&gate);
    auto pool = makePool(Fixture::makeEndpoint(2, 2, 1, 1));
    MMRPC_TEST_EXPECT_TRUE(pool->start().ok());
    MMRPC_TEST_EXPECT_TRUE(pool->waitUntilReady(3s));

    std::optional<Result<RpcResponse>> held;
    std::thread holder([&pool, &held] {
        held.emplace(pool->call("PoolService", "Hold", "a", 5s));
    });
    MMRPC_TEST_EXPECT_TRUE(gate.waitUntilEntered());

    auto stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.slots.size(), static_cast<std::size_t>(2));
    MMRPC_TEST_EXPECT_EQ(stats.slots[0].in_flight, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.slots[1].in_flight, static_cast<std::size_t>(0));

    // 此时唯一空闲名额在 slot 1；调用必须落到它而不是等 slot 0。
    auto echoed = pool->call("PoolService", "Echo", "b", 2s);
    MMRPC_TEST_EXPECT_TRUE(echoed.ok());
    if (echoed.ok()) {
        MMRPC_TEST_EXPECT_EQ(echoed.value().payload, "echo:b");
    }
    stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.slots[0].in_flight, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.slots[1].in_flight, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_EQ(stats.total_in_flight, static_cast<std::size_t>(1));

    gate.open();
    holder.join();
    if (!(held.has_value() && held->ok())) {
        std::cerr << "  [5] held failed: " << describe(held) << '\n';
    }
    MMRPC_TEST_EXPECT_TRUE(held.has_value() && held->ok());
    fixture().setGate(nullptr);
}

MMRPC_TEST_CASE("pool expands up to max_connections on demand") {
    HoldGate gate;
    fixture().setGate(&gate);
    auto pool = makePool(Fixture::makeEndpoint(1, 3, 1, 4));
    MMRPC_TEST_EXPECT_TRUE(pool->start().ok());
    MMRPC_TEST_EXPECT_TRUE(pool->waitUntilReady(3s));
    MMRPC_TEST_EXPECT_EQ(pool->stats().connection_count, static_cast<std::size_t>(1));

    const auto t0 = std::chrono::steady_clock::now();
    std::optional<Result<RpcResponse>> held;
    std::thread holder([&pool, &held] {
        held.emplace(pool->call("PoolService", "Hold", "a", 5s));
    });
    MMRPC_TEST_EXPECT_TRUE(gate.waitUntilEntered());
    const auto t1 = std::chrono::steady_clock::now();

    // 唯一连接已满载（max_inflight_per_connection=1）：新调用必须在 max_connections
    // 内建第二条连接并成功，而不是直接失败或一直等。
    auto echoed = pool->call("PoolService", "Echo", "expand", 5s);
    const auto t2 = std::chrono::steady_clock::now();
    MMRPC_TEST_EXPECT_TRUE(echoed.ok());
    if (echoed.ok()) {
        MMRPC_TEST_EXPECT_EQ(echoed.value().payload, "echo:expand");
    }
    auto stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.connection_count, static_cast<std::size_t>(2));
    MMRPC_TEST_EXPECT_EQ(stats.connected_count, static_cast<std::size_t>(2));
    MMRPC_TEST_EXPECT_EQ(stats.slots.size(), static_cast<std::size_t>(2));

    gate.open();
    const auto t3 = std::chrono::steady_clock::now();
    holder.join();
    if (!(held.has_value() && held->ok())) {
        std::cerr << "  [6] held failed: " << describe(held)
                  << " entered_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count()
                  << " echoed_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(t2 - t1).count()
                  << " open_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(t3 - t2).count()
                  << '\n';
    }
    MMRPC_TEST_EXPECT_TRUE(held.has_value() && held->ok());

    // 释放后再次调用不应继续扩连接。
    auto again = pool->call("PoolService", "Echo", "again", 2s);
    MMRPC_TEST_EXPECT_TRUE(again.ok());
    MMRPC_TEST_EXPECT_EQ(pool->stats().connection_count, static_cast<std::size_t>(2));
    fixture().setGate(nullptr);
}

MMRPC_TEST_CASE("full bounded wait queue returns RESOURCE_EXHAUSTED") {
    HoldGate gate;
    fixture().setGate(&gate);
    auto pool = makePool(Fixture::makeEndpoint(1, 1, 1, 1));
    MMRPC_TEST_EXPECT_TRUE(pool->start().ok());
    MMRPC_TEST_EXPECT_TRUE(pool->waitUntilReady(3s));

    std::optional<Result<RpcResponse>> held;
    std::thread holder([&pool, &held] {
        held.emplace(pool->call("PoolService", "Hold", "a", 5s));
    });
    MMRPC_TEST_EXPECT_TRUE(gate.waitUntilEntered());

    std::optional<Result<RpcResponse>> queued;
    std::thread waiter([&pool, &queued] {
        queued.emplace(pool->call("PoolService", "Echo", "queued", 5s));
    });
    MMRPC_TEST_EXPECT_TRUE(waitForWaitingRequests(*pool, 1));

    // 等待队列容量为 1 且已有 waiter：第三个请求必须立刻被拒绝。
    auto rejected = pool->call("PoolService", "Echo", "overflow", 1s);
    MMRPC_TEST_EXPECT_FALSE(rejected.ok());
    MMRPC_TEST_EXPECT_EQ(rejected.status().code(), StatusCode::kResourceExhausted);
    if (!rejected.ok()) {
        MMRPC_TEST_EXPECT_TRUE(rejected.status().message().find("wait queue") !=
                              std::string::npos);
    }

    gate.open();
    holder.join();
    waiter.join();
    if (!(held.has_value() && held->ok())) {
        std::cerr << "  [7] held failed: " << describe(held) << '\n';
    }
    if (!(queued.has_value() && queued->ok())) {
        std::cerr << "  [7] queued failed: " << describe(queued) << '\n';
    }
    MMRPC_TEST_EXPECT_TRUE(held.has_value() && held->ok());
    MMRPC_TEST_EXPECT_TRUE(queued.has_value() && queued->ok());
    MMRPC_TEST_EXPECT_EQ(pool->stats().waiting_requests, static_cast<std::size_t>(0));
    fixture().setGate(nullptr);
}

MMRPC_TEST_CASE("waiting request times out with DEADLINE_EXCEEDED") {
    HoldGate gate;
    fixture().setGate(&gate);
    auto pool = makePool(Fixture::makeEndpoint(1, 1, 1, 4));
    MMRPC_TEST_EXPECT_TRUE(pool->start().ok());
    MMRPC_TEST_EXPECT_TRUE(pool->waitUntilReady(3s));

    std::optional<Result<RpcResponse>> held;
    std::thread holder([&pool, &held] {
        held.emplace(pool->call("PoolService", "Hold", "a", 5s));
    });
    MMRPC_TEST_EXPECT_TRUE(gate.waitUntilEntered());

    const auto started = std::chrono::steady_clock::now();
    auto timed_out = pool->call("PoolService", "Echo", "wait", 200ms);
    const auto elapsed = std::chrono::steady_clock::now() - started;
    MMRPC_TEST_EXPECT_FALSE(timed_out.ok());
    MMRPC_TEST_EXPECT_EQ(timed_out.status().code(), StatusCode::kDeadlineExceeded);
    if (!timed_out.ok()) {
        // 与 channel 自己的 deadline 文案区分：这是 acquire() 的等待超时。
        MMRPC_TEST_EXPECT_TRUE(timed_out.status().message().find(
                                  "waiting for an available RPC connection") !=
                              std::string::npos);
    }
    MMRPC_TEST_EXPECT_TRUE(elapsed >= 150ms);
    MMRPC_TEST_EXPECT_TRUE(elapsed < 2s);

    gate.open();
    holder.join();
    if (!(held.has_value() && held->ok())) {
        std::cerr << "  [8] held failed: " << describe(held) << '\n';
    }
    MMRPC_TEST_EXPECT_TRUE(held.has_value() && held->ok());
    fixture().setGate(nullptr);
}

MMRPC_TEST_CASE("stop wakes a waiting caller with UNAVAILABLE") {
    HoldGate gate;
    fixture().setGate(&gate);
    auto pool = makePool(Fixture::makeEndpoint(1, 1, 1, 4));
    MMRPC_TEST_EXPECT_TRUE(pool->start().ok());
    MMRPC_TEST_EXPECT_TRUE(pool->waitUntilReady(3s));

    std::optional<Result<RpcResponse>> held;
    std::thread holder([&pool, &held] {
        held.emplace(pool->call("PoolService", "Hold", "a", 5s));
    });
    MMRPC_TEST_EXPECT_TRUE(gate.waitUntilEntered());

    std::optional<Result<RpcResponse>> waiting;
    std::thread waiter([&pool, &waiting] {
        waiting.emplace(pool->call("PoolService", "Echo", "wait", 5s));
    });
    MMRPC_TEST_EXPECT_TRUE(waitForWaitingRequests(*pool, 1));

    pool->stop();
    waiter.join();
    MMRPC_TEST_EXPECT_TRUE(waiting.has_value());
    if (waiting.has_value()) {
        MMRPC_TEST_EXPECT_FALSE(waiting->ok());
        MMRPC_TEST_EXPECT_EQ(waiting->status().code(), StatusCode::kUnavailable);
    }

    // stop() 对在途连接是优雅半关闭（shutdown write），在途 Hold 的终态取决于
    // 服务端响应与连接关闭的竞争，这里只断言它能返回、不挂死。
    gate.open();
    holder.join();
    MMRPC_TEST_EXPECT_TRUE(held.has_value());

    // stop() 之后新调用被拒绝。
    auto after_stop = pool->call("PoolService", "Echo", "x", 500ms);
    MMRPC_TEST_EXPECT_FALSE(after_stop.ok());
    MMRPC_TEST_EXPECT_EQ(after_stop.status().code(), StatusCode::kUnavailable);
    fixture().setGate(nullptr);
}

MMRPC_TEST_CASE("evicts repeatedly failing slots and records metrics") {
    // 服务端对 Kick 的响应超出 max_payload_length -> 服务端 forceClose；
    // 客户端调用以 UNAVAILABLE 失败且槽位已断开，记为一次传输失败。
    Endpoint endpoint = Fixture::makeEndpoint(1, 1, 1, 4);
    // 拉长重连退避，确保 release() 做健康检查时通道仍处于断开状态。
    endpoint.retry_initial_delay = 200ms;
    endpoint.retry_maximum_delay = 400ms;
    endpoint.max_slot_failures = 3;
    auto pool = makePool(endpoint);
    MMRPC_TEST_EXPECT_TRUE(pool->start().ok());
    MMRPC_TEST_EXPECT_TRUE(pool->waitUntilReady(3s));

    for (std::size_t failure = 1; failure <= 2; ++failure) {
        auto kicked = pool->call("PoolService", "Kick", "x", 3s);
        MMRPC_TEST_EXPECT_FALSE(kicked.ok());
        if (!kicked.ok()) {
            MMRPC_TEST_EXPECT_EQ(kicked.status().code(), StatusCode::kUnavailable);
        }
        auto stats = pool->stats();
        MMRPC_TEST_EXPECT_EQ(stats.connection_count, static_cast<std::size_t>(1));
        MMRPC_TEST_EXPECT_EQ(stats.slots[0].index, static_cast<std::size_t>(0));
        MMRPC_TEST_EXPECT_EQ(stats.slots[0].transport_failures, failure);
        MMRPC_TEST_EXPECT_EQ(stats.slots[0].consecutive_failures, failure);
        MMRPC_TEST_EXPECT_EQ(stats.total_calls, failure);
        MMRPC_TEST_EXPECT_EQ(stats.failed_calls, failure);
        MMRPC_TEST_EXPECT_EQ(stats.successful_calls, static_cast<std::size_t>(0));
        MMRPC_TEST_EXPECT_EQ(stats.evicted_slots, static_cast<std::size_t>(0));
    }

    // 第三次失败达到阈值：旧槽位被剔除并立即补建一条计数清零的新连接。
    auto third = pool->call("PoolService", "Kick", "x", 3s);
    MMRPC_TEST_EXPECT_FALSE(third.ok());
    if (!third.ok()) {
        MMRPC_TEST_EXPECT_EQ(third.status().code(), StatusCode::kUnavailable);
    }
    auto stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.evicted_slots, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.connection_count, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.slots.size(), static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.slots[0].index, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_EQ(stats.slots[0].transport_failures, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_EQ(stats.slots[0].consecutive_failures, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_EQ(stats.total_calls, static_cast<std::size_t>(3));
    MMRPC_TEST_EXPECT_EQ(stats.failed_calls, static_cast<std::size_t>(3));
    MMRPC_TEST_EXPECT_EQ(stats.successful_calls, static_cast<std::size_t>(0));

    // 替代连接建立后正常调用成功，成功计数增加且槽位保持健康。
    MMRPC_TEST_EXPECT_TRUE(waitForConnected(*pool, 1));
    auto echoed = pool->call("PoolService", "Echo", "after-evict", 3s);
    MMRPC_TEST_EXPECT_TRUE(echoed.ok());
    if (echoed.ok()) {
        MMRPC_TEST_EXPECT_EQ(echoed.value().payload, "echo:after-evict");
    }
    stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.total_calls, static_cast<std::size_t>(4));
    MMRPC_TEST_EXPECT_EQ(stats.successful_calls, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.failed_calls, static_cast<std::size_t>(3));
    MMRPC_TEST_EXPECT_EQ(stats.evicted_slots, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.connected_count, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.slots[0].consecutive_failures, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_EQ(stats.slots[0].in_flight, static_cast<std::size_t>(0));

    pool->stop();
}

MMRPC_TEST_CASE("latency histogram records end-to-end and per-slot call metrics") {
    HoldGate gate;
    fixture().setGate(&gate);
    auto pool = makePool(Fixture::makeEndpoint(1, 2, 4, 8));
    MMRPC_TEST_EXPECT_TRUE(pool->start().ok());
    MMRPC_TEST_EXPECT_TRUE(pool->waitUntilReady(3s));

    // 初始快照：空直方图，形状固定。
    auto stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.latency.count, static_cast<std::uint64_t>(0));
    MMRPC_TEST_EXPECT_EQ(stats.latency.meanMs(), 0.0);
    MMRPC_TEST_EXPECT_EQ(stats.latency.quantileMs(0.5), 0.0);
    MMRPC_TEST_EXPECT_EQ(stats.latency.bucket_upper_bounds_us.size(),
                        static_cast<std::size_t>(15));
    MMRPC_TEST_EXPECT_EQ(stats.latency.bucket_counts.size(), static_cast<std::size_t>(16));
    MMRPC_TEST_EXPECT_EQ(stats.slots.size(), static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.slots[0].latency.count, static_cast<std::uint64_t>(0));

    // 一次快速 Echo：端到端与槽位直方图各记录 1 次。
    auto echoed = pool->call("PoolService", "Echo", "latency", 2s);
    MMRPC_TEST_EXPECT_TRUE(echoed.ok());
    stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.total_calls, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.latency.count, static_cast<std::uint64_t>(1));
    MMRPC_TEST_EXPECT_TRUE(stats.latency.sum_ms > 0.0);
    MMRPC_TEST_EXPECT_TRUE(stats.latency.min_ms <= stats.latency.max_ms);
    MMRPC_TEST_EXPECT_TRUE(stats.latency.meanMs() >= stats.latency.min_ms);
    MMRPC_TEST_EXPECT_TRUE(stats.latency.meanMs() <= stats.latency.max_ms);
    MMRPC_TEST_EXPECT_TRUE(stats.latency.quantileMs(0.50) <= 100.0);
    MMRPC_TEST_EXPECT_TRUE(stats.latency.quantileMs(0.50) <= stats.latency.quantileMs(0.90));
    MMRPC_TEST_EXPECT_TRUE(stats.latency.quantileMs(0.90) <= stats.latency.quantileMs(0.99));
    MMRPC_TEST_EXPECT_EQ(stats.latency.quantileMs(1.0), stats.latency.max_ms);
    MMRPC_TEST_EXPECT_EQ(stats.slots[0].latency.count, static_cast<std::uint64_t>(1));

    // Hold 30ms 后放行：验证长延迟落入更高桶，且 p99 至少达到 25ms 桶的上界。
    std::optional<Result<RpcResponse>> held;
    std::thread holder([&pool, &held] {
        held.emplace(pool->call("PoolService", "Hold", "slow", 5s));
    });
    MMRPC_TEST_EXPECT_TRUE(gate.waitUntilEntered());
    std::this_thread::sleep_for(30ms);
    gate.open();
    holder.join();
    MMRPC_TEST_EXPECT_TRUE(held.has_value() && held->ok());

    // 一次服务端业务错误（方法不存在）也计入延迟直方图与 failed_calls。
    auto missing = pool->call("PoolService", "NoSuchMethod", "", 2s);
    MMRPC_TEST_EXPECT_FALSE(missing.ok());
    MMRPC_TEST_EXPECT_EQ(missing.status().code(), StatusCode::kNotFound);

    stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.total_calls, static_cast<std::size_t>(3));
    MMRPC_TEST_EXPECT_EQ(stats.successful_calls, static_cast<std::size_t>(2));
    MMRPC_TEST_EXPECT_EQ(stats.failed_calls, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.latency.count, static_cast<std::uint64_t>(3));
    MMRPC_TEST_EXPECT_EQ(stats.latency.bucket_upper_bounds_us.size(),
                        static_cast<std::size_t>(15));
    MMRPC_TEST_EXPECT_EQ(stats.latency.bucket_counts.size(), static_cast<std::size_t>(16));
    std::uint64_t bucket_total = 0;
    for (const auto count : stats.latency.bucket_counts) {
        bucket_total += count;
    }
    MMRPC_TEST_EXPECT_EQ(bucket_total, stats.latency.count);
    MMRPC_TEST_EXPECT_TRUE(stats.latency.max_ms >= 25.0);
    MMRPC_TEST_EXPECT_TRUE(stats.latency.quantileMs(0.99) >= 25.0);
    MMRPC_TEST_EXPECT_TRUE(stats.latency.quantileMs(0.99) <= 250.0);
    MMRPC_TEST_EXPECT_TRUE(stats.latency.meanMs() >= stats.latency.min_ms);
    MMRPC_TEST_EXPECT_TRUE(stats.latency.meanMs() <= stats.latency.max_ms);

    // 每次调用都记到某个槽位的通道级直方图；槽位计数之和等于总调用数。
    std::uint64_t slot_latency_total = 0;
    for (const auto& slot : stats.slots) {
        slot_latency_total += slot.latency.count;
        if (slot.latency.count > 0U) {
            MMRPC_TEST_EXPECT_EQ(slot.latency.bucket_counts.size(),
                                static_cast<std::size_t>(16));
            MMRPC_TEST_EXPECT_TRUE(slot.latency.min_ms <= slot.latency.max_ms);
        }
    }
    MMRPC_TEST_EXPECT_EQ(slot_latency_total, stats.latency.count);

    fixture().setGate(nullptr);
}

MMRPC_TEST_CASE("pool retry throttling shares one bucket and reports retry counters") {
    auto endpoint = Fixture::makeEndpoint(1, 1, 4, 8);
    endpoint.retry_initial_delay = 5ms;
    endpoint.retry_maximum_delay = 10ms;
    endpoint.max_slot_failures = 1000;
    auto pool = makePool(endpoint);

    mmrpc::rpc::RpcRetryOptions retry;
    retry.max_attempts = 3;
    retry.initial_delay = 20ms;
    retry.maximum_delay = 20ms;
    retry.multiplier = 1.0;
    retry.jitter_ratio = 0.0;
    MMRPC_TEST_EXPECT_TRUE(pool->setRetryOptions(retry).ok());

    mmrpc::rpc::RetryThrottleOptions bad;
    bad.enabled = true;
    bad.max_tokens = 1.0;
    bad.token_ratio = 0.1;
    MMRPC_TEST_EXPECT_FALSE(pool->setRetryThrottling(bad).ok());
    bad.max_tokens = 4.0;
    bad.token_ratio = 0.0;
    MMRPC_TEST_EXPECT_FALSE(pool->setRetryThrottling(bad).ok());

    MMRPC_TEST_EXPECT_TRUE(pool->start().ok());
    MMRPC_TEST_EXPECT_TRUE(pool->waitUntilReady(3s));

    // 令牌桶在 start() 之后配置：应对已存在的槽位立即生效，后续新建槽位继承。
    mmrpc::rpc::RetryThrottleOptions throttle;
    throttle.enabled = true;
    throttle.max_tokens = 4.0;
    throttle.token_ratio = 1.0;
    MMRPC_TEST_EXPECT_TRUE(pool->setRetryThrottling(throttle).ok());
    MMRPC_TEST_EXPECT_TRUE(pool->retryThrottlingOptions().enabled);
    MMRPC_TEST_EXPECT_EQ(pool->retryThrottlingOptions().max_tokens, 4.0);

    auto echoed = pool->call("PoolService", "Echo", "warm", 3s);
    MMRPC_TEST_EXPECT_TRUE(echoed.ok());

    mmrpc::rpc::RpcCallOptions idempotent;
    idempotent.idempotent = true;

    // 第一次 Kick：令牌 4 -> 3（允许一次重试）-> 2（<= 阈值 2，拒绝继续重试）。
    auto kick_one = pool->call("PoolService", "Kick", "x", 5s, idempotent);
    MMRPC_TEST_EXPECT_FALSE(kick_one.ok());
    if (!kick_one.ok()) {
        MMRPC_TEST_EXPECT_EQ(kick_one.status().code(), StatusCode::kUnavailable);
    }
    auto stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.failed_calls, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.retry_attempts, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.retry_throttled, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.retry_successes, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_EQ(stats.slots.size(), static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.slots[0].retry_attempts, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.slots[0].retry_throttled, static_cast<std::size_t>(1));

    // 一次成功恢复 1 个令牌（2 -> 3）；下一次 Kick 首次失败后令牌 2，直接拒绝重试。
    auto recovered = pool->call("PoolService", "Echo", "refill", 3s);
    MMRPC_TEST_EXPECT_TRUE(recovered.ok());
    auto kick_two = pool->call("PoolService", "Kick", "x", 5s, idempotent);
    MMRPC_TEST_EXPECT_FALSE(kick_two.ok());
    stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.failed_calls, static_cast<std::size_t>(2));
    MMRPC_TEST_EXPECT_EQ(stats.retry_attempts, static_cast<std::size_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.retry_throttled, static_cast<std::size_t>(2));

    // 关闭令牌桶后重试只受 max_attempts 预算约束（再调度 2 次重试）。
    MMRPC_TEST_EXPECT_TRUE(pool->setRetryThrottling({false, 0.0, 0.0}).ok());
    MMRPC_TEST_EXPECT_FALSE(pool->retryThrottlingOptions().enabled);
    auto kick_three = pool->call("PoolService", "Kick", "x", 5s, idempotent);
    MMRPC_TEST_EXPECT_FALSE(kick_three.ok());
    stats = pool->stats();
    MMRPC_TEST_EXPECT_EQ(stats.failed_calls, static_cast<std::size_t>(3));
    MMRPC_TEST_EXPECT_EQ(stats.retry_attempts, static_cast<std::size_t>(3));
    MMRPC_TEST_EXPECT_EQ(stats.retry_throttled, static_cast<std::size_t>(2));

    pool->stop();
}

MMRPC_TEST_MAIN()
