// 进程内 RPC 集成测试：起真实 RpcServer + RpcChannel 走 127.0.0.1 loopback，
// 断言一次远程调用在正常、异常、超时、取消、断连、重连、多路复用七种场景下的终态。
//
// 与 scripts/run_rpc_*_demo.sh 的区别：那些测试起两个 example 进程看 stdout，
// 只验证"能通"；这里在同一个进程里直接检查 StatusCode 和回调次数。
//
// 线程模型：
//   - server_loop_thread_ 跑 RpcServer 的 EventLoop
//   - client_loop_thread_ 跑 RpcChannel 的 EventLoop
//   - 主线程只做断言和同步 call()

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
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
#include "mmrpc/coroutine/task.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/event_loop_thread.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/rpc/rpc_channel.h"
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
using mmrpc::rpc::RpcCallHandle;
using mmrpc::rpc::RpcChannel;
using mmrpc::rpc::RpcRequestContext;
using mmrpc::rpc::RpcResponse;
using mmrpc::rpc::RpcServer;

constexpr std::uint16_t kPort = 18921;
// 第 13 节的假对端端口，与真实服务端分开。
constexpr std::uint16_t kFakePeerPort = 18922;

// 超时类断言需要给网络抖动留余量，但不能宽到让测试本身变慢。
constexpr auto kFastTimeout = 150ms;
// Slow handler 的最长执行时间。第 7 节依赖它长于 Kick 的调度延迟，
// 第 5/6 节依赖它长于客户端 deadline，靠协作式取消提前退出。
constexpr auto kSlowHandler = 3s;

std::string codeName(StatusCode code) {
    return std::string(mmrpc::base::statusCodeName(code));
}

// 一个最小的测试夹具：负责起两个 EventLoopThread 和 RpcServer/RpcChannel，
// 并保证析构顺序是 channel -> server -> client loop -> server loop。
class Fixture {
  public:
    explicit Fixture(mmrpc::rpc::CodecLimits server_limits)
        : server_thread_(mmrpc::net::EventLoopThread::ThreadInitCallback{}, "rpc-it-server"),
          client_thread_(mmrpc::net::EventLoopThread::ThreadInitCallback{}, "rpc-it-client") {
        server_loop_ = server_thread_.startLoop();
        client_loop_ = client_thread_.startLoop();
        server_ = std::make_unique<RpcServer>(server_loop_, InetAddress(kPort),
                                              "RpcIntegrationTestServer", server_limits);
        server_->setThreadCount(1);
        // 第 7 节需要两个 Slow 占住 worker 的同时 Kick 还能立即执行，所以开 3 个 worker。
        server_->setWorkerThreadCount(3);
        channel_ = RpcChannel::create(client_loop_, InetAddress("127.0.0.1", kPort),
                                      "RpcIntegrationTestChannel");
    }

    ~Fixture() {
        // RpcChannel 析构会 disconnect + failAllPending；必须先于 EventLoopThread。
        channel_.reset();
        // ~TcpServer 要求在自己的 EventLoop 线程里执行（assertInLoopThread），
        // 必须把 server 析构投递到 server_loop_ 并等待完成。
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

    // 端口探测必须在构造 Fixture 之前做：Acceptor 构造时就会 bind。
    // 探测 socket 设 SO_REUSEADDR 以匹配 Acceptor 的真实行为，
    // 否则上一轮测试留下的 TIME_WAIT 会让探测误报"端口被占"。
    [[nodiscard]] static bool portAvailable(std::uint16_t port) {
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

    [[nodiscard]] bool start() {
        // RpcServer::start() 内部的 EventLoopThreadPool::start 和 acceptor_->listen()
        // 都要求在 server_loop_ 线程执行（assertInLoopThread），必须投递过去。
        std::latch started{1};
        server_loop_->queueInLoop([this, &started] {
            server_->start();
            started.count_down();
        });
        started.wait();

        channel_->connect();
        // 服务端 start() 里 acceptor_->listen() 是 runInLoop 投递的，
        // 客户端 connect 也可能先于 listen 到达；TcpClient 自带重连，这里等够久即可。
        return channel_->waitUntilConnected(2s);
    }

    [[nodiscard]] RpcServer& server() { return *server_; }
    [[nodiscard]] RpcChannel& channel() { return *channel_; }
    [[nodiscard]] EventLoop& serverLoop() { return *server_loop_; }
    [[nodiscard]] EventLoop& clientLoop() { return *client_loop_; }

  private:
    EventLoopThread server_thread_;
    EventLoopThread client_thread_;
    EventLoop* server_loop_{nullptr};
    EventLoop* client_loop_{nullptr};
    std::unique_ptr<RpcServer> server_;
    std::shared_ptr<RpcChannel> channel_;
};

// 同步调用 + 断言状态码。
bool expectSyncStatus(Fixture& fixture, std::string_view method, std::string_view payload,
                      StatusCode expected, std::chrono::milliseconds timeout,
                      const char* label) {
    auto result = fixture.channel().call("TestService", std::string(method),
                                         std::string(payload), timeout);
    if (result.ok() != (expected == StatusCode::kOk)) {
        std::cerr << "[fail] " << label << ": expected " << codeName(expected)
                  << " but got " << (result.ok() ? "OK" : codeName(result.status().code()))
                  << " msg=" << (result.ok() ? "" : result.status().message()) << '\n';
        return false;
    }
    if (!result.ok() && result.status().code() != expected) {
        std::cerr << "[fail] " << label << ": expected " << codeName(expected)
                  << " but got " << codeName(result.status().code())
                  << " msg=" << result.status().message() << '\n';
        return false;
    }
    return true;
}

// 异步调用 + 等待回调 + 断言状态码与回调只触发一次。
// std::latch 没有带超时的 wait，这里用 condition_variable 实现可超时的完成信号。
struct AsyncOutcome {
    std::mutex mutex;
    std::condition_variable condition;
    bool ready{false};
    std::atomic_int callback_count{0};
    StatusCode code{StatusCode::kOk};
    std::string payload;
    std::string message;
    bool ok{true};

    void markReady() {
        {
            std::lock_guard lock(mutex);
            ready = true;
        }
        condition.notify_all();
    }

    [[nodiscard]] bool waitUntil(std::chrono::steady_clock::time_point deadline) {
        std::unique_lock lock(mutex);
        return condition.wait_until(lock, deadline, [this] { return ready; });
    }

    void record(Result<RpcResponse> result) {
        callback_count.fetch_add(1);
        if (result.ok()) {
            ok = true;
            payload = result.value().payload;
        } else {
            ok = false;
            code = result.status().code();
            message = std::string(result.status().message());
        }
        markReady();
    }
};

bool expectAsyncStatus(Fixture& fixture, std::string_view method, std::string_view payload,
                       StatusCode expected, std::chrono::milliseconds timeout,
                       const char* label) {
    auto outcome = std::make_shared<AsyncOutcome>();
    (void)fixture.channel().callAsync(
        "TestService", std::string(method), std::string(payload), timeout,
        [outcome](Result<RpcResponse> result) { outcome->record(std::move(result)); });
    if (!outcome->waitUntil(std::chrono::steady_clock::now() + 5s)) {
        std::cerr << "[fail] " << label << ": callback never fired\n";
        return false;
    }
    if (outcome->callback_count.load() != 1) {
        std::cerr << "[fail] " << label << ": callback fired " << outcome->callback_count.load()
                  << " times, expected exactly 1\n";
        return false;
    }
    if (expected == StatusCode::kOk) {
        if (!outcome->ok) {
            std::cerr << "[fail] " << label << ": expected OK but got " << codeName(outcome->code)
                      << " msg=" << outcome->message << '\n';
            return false;
        }
        return true;
    }
    if (outcome->ok || outcome->code != expected) {
        std::cerr << "[fail] " << label << ": expected " << codeName(expected) << " but got "
                  << (outcome->ok ? "OK" : codeName(outcome->code)) << " msg=" << outcome->message
                  << '\n';
        return false;
    }
    return true;
}

// 第 14 节：C++20 协程调用包装。co_await 一次 coCall，把最终 Result 交回给
// 调用方 Task，由主线程 get() 驱动并断言。
mmrpc::coroutine::Task<Result<RpcResponse>> coCallEcho(RpcChannel& channel,
                                                        std::string method,
                                                        std::string payload,
                                                        std::chrono::milliseconds timeout) {
    auto result = co_await channel.coCall("TestService", std::move(method),
                                          std::move(payload), timeout);
    co_return result;
}

}  // namespace

int main() {
    using namespace std::chrono_literals;

    // 端口探测：连续运行时上一次的 TIME_WAIT 可能还没过期（WSL2 上尤其明显）。
    // 不直接 skip——那会让 CI 把"没跑"当"通过"。等最多 30s 让它过去。
    if (!Fixture::portAvailable(kPort) || !Fixture::portAvailable(kFakePeerPort)) {
        std::cerr << "[wait] test ports still in TIME_WAIT, retrying for up to 30s\n";
        bool ready = false;
        for (int attempt = 0; attempt < 30; ++attempt) {
            std::this_thread::sleep_for(1s);
            if (Fixture::portAvailable(kPort) && Fixture::portAvailable(kFakePeerPort)) {
                ready = true;
                break;
            }
        }
        if (!ready) {
            std::cerr << "[skip] ports " << kPort << "/" << kFakePeerPort
                      << " unavailable after 30s; RPC integration test skipped\n";
            return EXIT_SUCCESS;
        }
    }

    // 服务端限制 payload 为 1 KiB，使 Kick 方法返回 4 KiB 时 sendResponse 编码失败并 forceClose。
    mmrpc::rpc::CodecLimits server_limits;
    server_limits.max_payload_length = 1024U;

    Fixture fixture(server_limits);
    MMRPC_CHECK(fixture.start());

    // handler 执行计数与"服务端观察到取消"标记。用 atomic 而不是 latch，
    // 因为 Slow 会被调用多次，latch 在计数归零后再 count_down 是未定义行为。
    auto handler_entered = std::make_shared<std::atomic_int>(0);
    auto cancel_observed = std::make_shared<std::atomic_bool>(false);

    // ---- 注册服务端方法 ----
    auto status = fixture.server().registerMethod(
        "TestService", "Echo",
        [](std::string_view payload, const RpcRequestContext&) -> Result<std::string> {
            return "echo:" + std::string(payload);
        });
    MMRPC_CHECK(status.ok());

    status = fixture.server().registerMethod(
        "TestService", "Throw",
        [](std::string_view, const RpcRequestContext&) -> Result<std::string> {
            throw std::runtime_error("handler exploded");
        });
    MMRPC_CHECK(status.ok());

    status = fixture.server().registerMethod(
        "TestService", "Fail",
        [](std::string_view, const RpcRequestContext&) -> Result<std::string> {
            return Status(StatusCode::kUnimplemented, "method deliberately not implemented");
        });
    MMRPC_CHECK(status.ok());

    status = fixture.server().registerMethod(
        "TestService", "Kick",
        [](std::string_view, const RpcRequestContext&) -> Result<std::string> {
            return std::string(4096U, 'x');  // 超过 server_limits.max_payload_length
        });
    MMRPC_CHECK(status.ok());

    // [15] 首次返回超限响应迫使服务端 forceClose，重试尝试再返回正常响应；
    // 用于验证 idempotent 调用在传输层失败后能跨重连成功。
    auto kick_once_calls = std::make_shared<std::atomic_int>(0);
    auto kick_non_idempotent_calls = std::make_shared<std::atomic_int>(0);
    status = fixture.server().registerMethod(
        "TestService", "KickOnce",
        [kick_once_calls](std::string_view, const RpcRequestContext&) -> Result<std::string> {
            if (kick_once_calls->fetch_add(1) == 0) {
                return std::string(4096U, 'x');
            }
            return std::string("recovered");
        });
    MMRPC_CHECK(status.ok());
    status = fixture.server().registerMethod(
        "TestService", "KickAlways",
        [kick_non_idempotent_calls](std::string_view,
                                    const RpcRequestContext&) -> Result<std::string> {
            kick_non_idempotent_calls->fetch_add(1);
            return std::string(4096U, 'x');
        });
    MMRPC_CHECK(status.ok());

    // Slow 会阻塞直到被取消或超时，用于观察服务端协作式取消。
    status = fixture.server().registerMethod(
        "TestService", "Slow",
        [handler_entered, cancel_observed](std::string_view payload,
                                           const RpcRequestContext& context)
            -> Result<std::string> {
            handler_entered->fetch_add(1);
            const auto until = std::chrono::steady_clock::now() + kSlowHandler;
            while (std::chrono::steady_clock::now() < until) {
                if (context.isCancellationRequested()) {
                    cancel_observed->store(true);
                    return Status(StatusCode::kCancelled, "handler observed cancellation");
                }
                std::this_thread::sleep_for(5ms);
            }
            return "slow:" + std::string(payload);
        });
    MMRPC_CHECK(status.ok());

    // ---- 1. 正常往返（同步 + 异步） ----
    std::cout << "[1] normal round-trip\n";
    {
        auto result = fixture.channel().call("TestService", "Echo", "hello", 2s);
        MMRPC_CHECK(result.ok());
        MMRPC_CHECK(result.value().payload == "echo:hello");
        MMRPC_CHECK(result.value().metadata.status_code == StatusCode::kOk);
        MMRPC_CHECK(result.value().metadata.server_elapsed_us > 0U);
    }
    MMRPC_CHECK(expectAsyncStatus(fixture, "Echo", "async", StatusCode::kOk, 2s,
                                   "async echo"));

    // ---- 2. handler 抛异常 -> INTERNAL ----
    std::cout << "[2] handler exception -> INTERNAL\n";
    MMRPC_CHECK(expectSyncStatus(fixture, "Throw", "", StatusCode::kInternal, 2s,
                                  "handler exception sync"));
    MMRPC_CHECK(expectAsyncStatus(fixture, "Throw", "", StatusCode::kInternal, 2s,
                                   "handler exception async"));

    // ---- 3. 方法不存在 -> NOT_FOUND ----
    std::cout << "[3] unknown method -> NOT_FOUND\n";
    MMRPC_CHECK(expectSyncStatus(fixture, "NoSuchMethod", "", StatusCode::kNotFound, 2s,
                                  "unknown method sync"));
    MMRPC_CHECK(expectAsyncStatus(fixture, "NoSuchMethod", "", StatusCode::kNotFound, 2s,
                                   "unknown method async"));

    // ---- 4. handler 返回错误 Status -> 透传 ----
    std::cout << "[4] handler error status passthrough\n";
    MMRPC_CHECK(expectSyncStatus(fixture, "Fail", "", StatusCode::kUnimplemented, 2s,
                                  "unimplemented passthrough"));

    // ---- 5. 客户端 deadline -> DEADLINE_EXCEEDED，服务端通过 CANCEL 帧观察到取消 ----
    std::cout << "[5] client deadline -> DEADLINE_EXCEEDED + server-side cancel\n";
    {
        cancel_observed->store(false);
        const int entered_before = handler_entered->load();

        const auto started = std::chrono::steady_clock::now();
        MMRPC_CHECK(expectSyncStatus(fixture, "Slow", "", StatusCode::kDeadlineExceeded,
                                      kFastTimeout, "deadline sync"));
        const auto elapsed = std::chrono::steady_clock::now() - started;
        // 客户端必须在 deadline 附近返回，不能等 handler 跑完 3 秒。
        MMRPC_CHECK(elapsed < 2s);
        MMRPC_CHECK(handler_entered->load() > entered_before);

        // 客户端超时后会补发 CANCEL 帧；服务端 handler 轮询 token 后应观察到取消。
        // 给 worker 一点时间从 sleep(5ms) 里醒来并检查 token。
        bool observed = false;
        for (int attempt = 0; attempt < 400 && !observed; ++attempt) {
            observed = cancel_observed->load();
            if (!observed) {
                std::this_thread::sleep_for(5ms);
            }
        }
        MMRPC_CHECK(observed);

        MMRPC_CHECK(expectAsyncStatus(fixture, "Slow", "", StatusCode::kDeadlineExceeded,
                                       kFastTimeout, "deadline async"));
    }

    // ---- 6. 主动取消 -> CANCELLED，回调恰好一次，服务端观察到取消 ----
    std::cout << "[6] explicit cancel -> CANCELLED, callback exactly once\n";
    {
        cancel_observed->store(false);
        auto outcome = std::make_shared<AsyncOutcome>();
        auto handle = fixture.channel().callAsync(
            "TestService", "Slow", "", 10s,
            [outcome](Result<RpcResponse> result) { outcome->record(std::move(result)); });
        MMRPC_CHECK(handle.valid());
        std::this_thread::sleep_for(100ms);  // 让请求先发出去
        handle.cancel();
        MMRPC_CHECK(outcome->waitUntil(std::chrono::steady_clock::now() + 5s));
        MMRPC_CHECK(outcome->callback_count.load() == 1);
        MMRPC_CHECK(!outcome->ok);
        MMRPC_CHECK(outcome->code == StatusCode::kCancelled);

        // 显式 cancel 同样发送 CANCEL 帧；服务端 handler 轮询 token 后应观察到取消。
        bool observed = false;
        for (int attempt = 0; attempt < 400 && !observed; ++attempt) {
            observed = cancel_observed->load();
            if (!observed) {
                std::this_thread::sleep_for(5ms);
            }
        }
        MMRPC_CHECK(observed);

        // 再次 cancel 同一个 handle 必须是 no-op，不能再次触发回调。
        handle.cancel();
        std::this_thread::sleep_for(100ms);
        MMRPC_CHECK(outcome->callback_count.load() == 1);
    }

    // ---- 7. 服务端 forceClose -> 所有 pending 收到 UNAVAILABLE ----
    std::cout << "[7] server forceClose -> all pending UNAVAILABLE\n";
    {
        // 同时挂两个 Slow 请求，再发一个 Kick 触发服务端 forceClose。
        auto first = std::make_shared<AsyncOutcome>();
        auto second = std::make_shared<AsyncOutcome>();
        (void)fixture.channel().callAsync(
            "TestService", "Slow", "", 10s,
            [first](Result<RpcResponse> result) { first->record(std::move(result)); });
        (void)fixture.channel().callAsync(
            "TestService", "Slow", "", 10s,
            [second](Result<RpcResponse> result) { second->record(std::move(result)); });
        std::this_thread::sleep_for(100ms);
        MMRPC_CHECK(fixture.channel().pendingCallCount() >= 2U);

        // Kick 本身也会因为连接关闭而失败，状态码取决于竞争，这里不严格断言。
        // 超时给 10s 是为了让它一定能排到 worker（两个 Slow 各占一个，第三个空闲）。
        (void)fixture.channel().callAsync(
            "TestService", "Kick", "", 10s,
            [](Result<RpcResponse>) {});

        MMRPC_CHECK(first->waitUntil(std::chrono::steady_clock::now() + 5s));
        MMRPC_CHECK(second->waitUntil(std::chrono::steady_clock::now() + 5s));
        MMRPC_CHECK(first->callback_count.load() == 1);
        MMRPC_CHECK(second->callback_count.load() == 1);
        MMRPC_CHECK(!first->ok);
        MMRPC_CHECK(!second->ok);
        MMRPC_CHECK(first->code == StatusCode::kUnavailable);
        MMRPC_CHECK(second->code == StatusCode::kUnavailable);
    }

    // ---- 8. 重连后新请求成功 ----
    std::cout << "[8] reconnect then new call succeeds\n";
    {
        // 缩短重连退避，确保本段重连在测试时限内完成（TcpClient 默认即启用退避重连）。
        fixture.channel().setReconnectBackoff(50ms, 500ms, 2.0);
        fixture.channel().connect();
        const bool reconnected = fixture.channel().waitUntilConnected(5s);
        MMRPC_CHECK(reconnected);
        MMRPC_CHECK(expectSyncStatus(fixture, "Echo", "after-reconnect", StatusCode::kOk, 5s,
                                      "echo after reconnect"));
    }

    // ---- 9. 多路复用：同一连接并发 64 个请求，响应回到正确的 pending ----
    std::cout << "[9] multiplexing 64 concurrent calls on one connection\n";
    {
        constexpr int kCalls = 64;
        std::vector<std::shared_ptr<AsyncOutcome>> outcomes;
        outcomes.reserve(kCalls);
        for (int index = 0; index < kCalls; ++index) {
            auto outcome = std::make_shared<AsyncOutcome>();
            outcomes.push_back(outcome);
            (void)fixture.channel().callAsync(
                "TestService", "Echo", "mux-" + std::to_string(index), 5s,
                [outcome](Result<RpcResponse> result) { outcome->record(std::move(result)); });
        }
        for (std::size_t index = 0; index < outcomes.size(); ++index) {
            MMRPC_CHECK(outcomes[index]->waitUntil(std::chrono::steady_clock::now() + 10s));
            MMRPC_CHECK(outcomes[index]->callback_count.load() == 1);
            MMRPC_CHECK(outcomes[index]->ok);
            MMRPC_CHECK(outcomes[index]->payload == "echo:mux-" + std::to_string(index));
        }
        MMRPC_CHECK(fixture.channel().pendingCallCount() == 0U);
    }

    // ---- 10. pending 表在断连后清空 ----
    std::cout << "[10] pending table drained after disconnect\n";
    {
        fixture.channel().disconnect();
        MMRPC_CHECK(fixture.channel().waitUntilDisconnected(5s));
        MMRPC_CHECK(fixture.channel().pendingCallCount() == 0U);
    }

    // ---- 11. 心跳：空闲时发 PING，PONG 回来后连接保持可用 ----
    std::cout << "[11] heartbeat PING/PONG keeps idle connection alive\n";
    {
        mmrpc::rpc::HeartbeatOptions heartbeat;
        heartbeat.enabled = true;
        heartbeat.idle_interval = 100ms;
        heartbeat.pong_timeout = 1s;
        // 此时连接已断开，允许配置。
        MMRPC_CHECK(fixture.channel().setHeartbeatOptions(heartbeat).ok());

        fixture.channel().connect();
        MMRPC_CHECK(fixture.channel().waitUntilConnected(5s));
        const auto pings_before = fixture.channel().heartbeatPingCount();

        // 空闲 1s：预期至少发 2-3 次 PING（interval 100ms，每次 tick 距上次收帧超过 100ms 就发）。
        std::this_thread::sleep_for(1s);
        MMRPC_CHECK(fixture.channel().heartbeatPingCount() >= pings_before + 2U);
        // 所有 PONG 都应已返回，不应处于等待状态。
        MMRPC_CHECK(!fixture.channel().heartbeatAwaitingPong());
        MMRPC_CHECK(fixture.channel().connected());
        // 心跳期间连接仍可正常处理请求。
        MMRPC_CHECK(expectSyncStatus(fixture, "Echo", "during-heartbeat", StatusCode::kOk, 2s,
                                      "echo during heartbeat"));

        // 关闭心跳后不应再发 PING。
        fixture.channel().disconnect();
        MMRPC_CHECK(fixture.channel().waitUntilDisconnected(5s));
        const auto pings_after_disconnect = fixture.channel().heartbeatPingCount();
        std::this_thread::sleep_for(300ms);
        MMRPC_CHECK(fixture.channel().heartbeatPingCount() == pings_after_disconnect);
    }

    // ---- 12. 心跳配置校验 + 连接中拒绝修改 ----
    std::cout << "[12] heartbeat option validation\n";
    {
        mmrpc::rpc::HeartbeatOptions bad;
        bad.enabled = true;
        bad.idle_interval = 10ms;  // 低于 50ms 下限
        MMRPC_CHECK(!fixture.channel().setHeartbeatOptions(bad).ok());

        mmrpc::rpc::HeartbeatOptions bad2;
        bad2.enabled = true;
        bad2.pong_timeout = 0ms;
        MMRPC_CHECK(!fixture.channel().setHeartbeatOptions(bad2).ok());

        mmrpc::rpc::HeartbeatOptions good;
        good.enabled = true;
        good.idle_interval = 200ms;
        MMRPC_CHECK(fixture.channel().setHeartbeatOptions(good).ok());

        fixture.channel().connect();
        MMRPC_CHECK(fixture.channel().waitUntilConnected(5s));
        // 连接活跃时拒绝修改。
        MMRPC_CHECK(!fixture.channel().setHeartbeatOptions(good).ok());
    }

    // ---- 13. 协议版本协商 + 错误帧类型 -> 断连（而不是静默复用） ----
    std::cout << "[13] protocol version negotiation + wrong frame type closes connection\n";
    {
        // 13a. 编解码层：版本 0 和 高于 kMax 的版本都必须被拒绝，错误信息带版本范围。
        mmrpc::rpc::RpcCodec codec;
        for (const std::uint8_t bad_version :
             {static_cast<std::uint8_t>(0),
              static_cast<std::uint8_t>(mmrpc::rpc::kMaxSupportedProtocolVersion + 1U),
              static_cast<std::uint8_t>(0xFFU)}) {
            mmrpc::rpc::RpcFrame frame;
            frame.version = bad_version;
            frame.frame_type = mmrpc::rpc::FrameType::kRequest;
            frame.request_id = 1U;
            const auto encoded = codec.encode(frame);
            MMRPC_CHECK(!encoded.ok());
            MMRPC_CHECK(encoded.status().code() == StatusCode::kInvalidArgument);
            MMRPC_CHECK(encoded.status().message().find("protocol version") !=
                         std::string::npos);
        }

        // 13b. 服务端：原始 socket 发一个 version=0 的帧，服务端必须关闭连接。
        //      关闭的判据是 recv 返回 0（EOF），而不是超时。
        {
            const int raw = ::socket(AF_INET, SOCK_STREAM, 0);
            MMRPC_CHECK(raw >= 0);
            sockaddr_in address{};
            address.sin_family = AF_INET;
            address.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
            address.sin_port = ::htons(kPort);
            MMRPC_CHECK(::connect(raw, reinterpret_cast<sockaddr*>(&address),
                                  sizeof(address)) == 0);

            // 手工拼帧：合法 magic + 非法版本，其余字段保持最小合法值。
            std::string bytes(mmrpc::rpc::kProtocolMagic.data(),
                              mmrpc::rpc::kProtocolMagic.size());
            bytes.push_back(static_cast<char>(0));  // version = 0 (unsupported)
            bytes.push_back(static_cast<char>(mmrpc::rpc::FrameType::kRequest));
            bytes.append(2, '\0');  // flags
            bytes.append(8, '\0');  // request_id = 0 -> 也是非法，但版本校验先失败
            bytes.append(4, '\0');  // metadata_length
            bytes.append(4, '\0');  // payload_length
            bytes.append(8, '\0');  // reserved
            MMRPC_CHECK(bytes.size() == mmrpc::rpc::kWireHeaderSize);
            MMRPC_CHECK(::send(raw, bytes.data(), bytes.size(), 0) ==
                         static_cast<ssize_t>(bytes.size()));

            timeval tv{};
            tv.tv_sec = 3;
            tv.tv_usec = 0;
            (void)::setsockopt(raw, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
            char scratch[16];
            const ssize_t received = ::recv(raw, scratch, sizeof(scratch), 0);
            MMRPC_CHECK(received == 0);  // EOF: server closed
            ::close(raw);
        }

        // 13c. 客户端：收到非 RESPONSE/PONG 帧时，所有 pending 必须 PROTOCOL_ERROR，
        //      且连接必须被关闭（通过随后重新 connect 并成功调用来证明状态已复位）。
        //      构造方式：起一个假的"服务端"，它 accept 后立刻发一个 REQUEST 帧。
        //      RpcChannel 收到后应 failAllPending(PROTOCOL_ERROR) + forceClose。
        class FakePeer {
          public:
            explicit FakePeer(std::uint16_t port) : port_(port) {
                listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
                if (listen_fd_ < 0) {
                    throw std::runtime_error("FakePeer socket() failed");
                }
                int reuse = 1;
                (void)::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
                sockaddr_in address{};
                address.sin_family = AF_INET;
                address.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
                address.sin_port = ::htons(port_);
                if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) !=
                        0 ||
                    ::listen(listen_fd_, 4) != 0) {
                    ::close(listen_fd_);
                    listen_fd_ = -1;
                    throw std::runtime_error("FakePeer bind/listen failed on port " +
                                             std::to_string(port_));
                }
                thread_ = std::thread([this] {
                    // 循环 accept：客户端 forceClose 后会自动重连，每次都再"骗"它一次。
                    while (!stopped_.load()) {
                        const int client = ::accept(listen_fd_, nullptr, nullptr);
                        if (client < 0) {
                            break;
                        }
                        // 先等客户端真正发来数据（即 pending 已经在表里、REQUEST 已经
                        // 在路上），再回一个非法的 REQUEST 帧。如果 accept 后立刻发，
                        // 客户端可能在 startCallInLoop 之前就收到它，此时 pending 表
                        // 为空，failAllPending 无事可做，测试会退化为断连竞态。
                        // MSG_PEEK 不消费数据，只等"有东西到了"这个信号。
                        bool peer_sent_something = false;
                        char probe[64];
                        while (!stopped_.load()) {
                            const ssize_t peeked =
                                ::recv(client, probe, sizeof(probe), MSG_PEEK);
                            if (peeked > 0) {
                                peer_sent_something = true;
                                break;
                            }
                            if (peeked == 0 || errno != EINTR) {
                                break;  // EOF 或硬错误：对端已经走了
                            }
                        }
                        if (!peer_sent_something) {
                            ::close(client);
                            continue;
                        }
                        mmrpc::rpc::RpcCodec codec;
                        mmrpc::rpc::RpcFrame frame;
                        frame.frame_type = mmrpc::rpc::FrameType::kRequest;
                        frame.request_id = 4242U;
                        const auto encoded = codec.encode(frame);
                        if (encoded.ok()) {
                            (void)::send(client, encoded.value().data(), encoded.value().size(),
                                         0);
                        }
                        // 阻塞到对端关闭（EOF），避免客户端读到 RST 而不是 FIN。
                        char scratch[64];
                        while (!stopped_.load() &&
                               ::recv(client, scratch, sizeof(scratch), 0) > 0) {
                        }
                        ::close(client);
                    }
                });
            }
            ~FakePeer() {
                stopped_.store(true);
                if (listen_fd_ >= 0) {
                    ::shutdown(listen_fd_, SHUT_RDWR);
                    ::close(listen_fd_);
                }
                if (thread_.joinable()) {
                    thread_.join();
                }
            }

          private:
            std::uint16_t port_;
            int listen_fd_{-1};
            std::atomic_bool stopped_{false};
            std::thread thread_;
        };

        // FakePeer 的生命周期限定在这个 scope：断连证明之后它被析构（关掉 listen），
        // 这样后续的重连不可能成功，"after" 请求只能拿到 UNAVAILABLE，断言才是确定的。
        {
            FakePeer fake_peer(kFakePeerPort);
            auto rogue_channel = RpcChannel::create(&fixture.clientLoop(),
                                                    InetAddress("127.0.0.1", kFakePeerPort),
                                                    "RogueServerChannel");
            rogue_channel->connect();
            MMRPC_CHECK(rogue_channel->waitUntilConnected(2s));

            // 第一轮：发请求 -> 假对端回 REQUEST 帧 -> 客户端必须 PROTOCOL_ERROR + 断连。
            auto outcome = std::make_shared<AsyncOutcome>();
            (void)rogue_channel->callAsync(
                "TestService", "Ping", "x", 1s,
                [outcome](Result<RpcResponse> result) { outcome->record(std::move(result)); });
            MMRPC_CHECK(outcome->waitUntil(std::chrono::steady_clock::now() + 5s));
            MMRPC_CHECK(outcome->callback_count.load() == 1);
            if (outcome->code != StatusCode::kProtocolError) {
                std::cerr << "  [13c] got " << codeName(outcome->code) << " (" << outcome->message
                          << ") instead of PROTOCOL_ERROR\n";
            }
            MMRPC_CHECK(outcome->code == StatusCode::kProtocolError);

            // 断连的证明：连接指针被清空（onConnection(false) -> connection_.reset()）。
            // 注意 RpcChannel::waitUntilDisconnected 等的是 !connection_，而不是
            // connection_->connected()==false；前者才是"已彻底释放"的判据。
            MMRPC_CHECK(rogue_channel->waitUntilDisconnected(3s));

            // 停止自动重连，并把 channel 的生命周期钉到 scope 结束，确保
            // FakePeer 析构时没有残留连接再去打它。
            rogue_channel->disconnect();
        }

        {
            // 没有任何对端在监听：这个调用只能以 UNAVAILABLE 终结（callAsync 不等
            // 连接，pending 被快速失败而不是静默挂到 deadline）。
            auto orphan = RpcChannel::create(&fixture.clientLoop(),
                                             InetAddress("127.0.0.1", kFakePeerPort),
                                             "OrphanChannel");
            auto after = std::make_shared<AsyncOutcome>();
            (void)orphan->callAsync(
                "TestService", "Ping", "y", 300ms,
                [after](Result<RpcResponse> result) { after->record(std::move(result)); });
            MMRPC_CHECK(after->waitUntil(std::chrono::steady_clock::now() + 5s));
            MMRPC_CHECK(after->callback_count.load() == 1);
            MMRPC_CHECK(after->code == StatusCode::kUnavailable);
        }

        // 13d. 服务端：编码合法但角色错误的帧（客户端发来 RESPONSE）。服务端必须直接
        //      关闭连接，而不是回一个 PROTOCOL_ERROR 响应或静默忽略——与客户端
        //      handleFrame 对称。关闭的判据是 recv 返回 0（EOF）；如果服务端选择回
        //      PROTOCOL_ERROR 响应，recv 会先收到非零字节。
        {
            const int raw = ::socket(AF_INET, SOCK_STREAM, 0);
            MMRPC_CHECK(raw >= 0);
            sockaddr_in address{};
            address.sin_family = AF_INET;
            address.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
            address.sin_port = ::htons(kPort);
            MMRPC_CHECK(::connect(raw, reinterpret_cast<sockaddr*>(&address),
                                  sizeof(address)) == 0);

            mmrpc::rpc::RpcCodec raw_codec;
            mmrpc::rpc::RpcFrame frame;
            frame.frame_type = mmrpc::rpc::FrameType::kResponse;
            frame.request_id = 7U;
            const auto encoded = raw_codec.encode(frame);
            MMRPC_CHECK(encoded.ok());
            MMRPC_CHECK(::send(raw, encoded.value().data(), encoded.value().size(), 0) ==
                         static_cast<ssize_t>(encoded.value().size()));

            timeval tv{};
            tv.tv_sec = 3;
            tv.tv_usec = 0;
            (void)::setsockopt(raw, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
            char scratch[64];
            const ssize_t received = ::recv(raw, scratch, sizeof(scratch), 0);
            if (received != 0) {
                std::cerr << "  [13d] expected EOF after role-inappropriate frame, got "
                          << received << '\n';
            }
            MMRPC_CHECK(received == 0);
            ::close(raw);
        }
    }

    // ---- 14. C++20 协程 coCall：成功、错误透传、deadline（含服务端观察取消） ----
    std::cout << "[14] coroutine coCall: success, error passthrough, deadline\n";
    {
        auto ok_task = coCallEcho(fixture.channel(), "Echo", "coro", 2s);
        auto ok_result = ok_task.get();
        MMRPC_CHECK(ok_result.ok());
        MMRPC_CHECK(ok_result.value().payload == "echo:coro");

        auto not_found_task = coCallEcho(fixture.channel(), "NoSuchMethod", "", 2s);
        auto not_found_result = not_found_task.get();
        MMRPC_CHECK(!not_found_result.ok());
        MMRPC_CHECK(not_found_result.status().code() == StatusCode::kNotFound);

        cancel_observed->store(false);
        const auto coro_started = std::chrono::steady_clock::now();
        auto deadline_task = coCallEcho(fixture.channel(), "Slow", "", kFastTimeout);
        auto deadline_result = deadline_task.get();
        const auto coro_elapsed = std::chrono::steady_clock::now() - coro_started;
        MMRPC_CHECK(!deadline_result.ok());
        MMRPC_CHECK(deadline_result.status().code() == StatusCode::kDeadlineExceeded);
        MMRPC_CHECK(coro_elapsed < 2s);

        // 协程路径与同步/回调路径共用同一 deadline + CANCEL 链路。
        bool observed = false;
        for (int attempt = 0; attempt < 400 && !observed; ++attempt) {
            observed = cancel_observed->load();
            if (!observed) {
                std::this_thread::sleep_for(5ms);
            }
        }
        MMRPC_CHECK(observed);
    }

    // ---- 15. 客户端自动重试：仅 idempotent 调用、仅传输层失败、受预算和 deadline 约束 ----
    std::cout << "[15] idempotent transport retry: gate, backoff, cancel, cross-reconnect success\n";
    {
        // 15a. 策略校验。
        mmrpc::rpc::RpcRetryOptions bad;
        bad.max_attempts = 0;
        MMRPC_CHECK(!fixture.channel().setRetryOptions(bad).ok());
        bad = {};
        bad.initial_delay = 0ms;
        MMRPC_CHECK(!fixture.channel().setRetryOptions(bad).ok());
        bad = {};
        bad.initial_delay = 200ms;
        bad.maximum_delay = 50ms;
        MMRPC_CHECK(!fixture.channel().setRetryOptions(bad).ok());
        bad = {};
        bad.multiplier = 0.5;
        MMRPC_CHECK(!fixture.channel().setRetryOptions(bad).ok());

        mmrpc::rpc::RpcRetryOptions good;
        good.max_attempts = 3;
        good.initial_delay = 80ms;
        good.maximum_delay = 200ms;
        good.multiplier = 2.0;
        MMRPC_CHECK(fixture.channel().setRetryOptions(good).ok());

        // 15b. 无可达服务端：idempotent=false 立刻失败；idempotent=true 按 80ms+160ms
        //      退避尝试 3 次后才失败，且回调只触发一次。
        auto orphan = RpcChannel::create(&fixture.clientLoop(),
                                         InetAddress("127.0.0.1", kFakePeerPort),
                                         "RetryOrphanChannel");
        MMRPC_CHECK(orphan->setRetryOptions(good).ok());

        {
            auto outcome = std::make_shared<AsyncOutcome>();
            const auto start = std::chrono::steady_clock::now();
            (void)orphan->callAsync(
                "TestService", "Ping", "no-retry", 2s,
                [outcome](Result<RpcResponse> result) { outcome->record(std::move(result)); });
            MMRPC_CHECK(outcome->waitUntil(std::chrono::steady_clock::now() + 5s));
            const auto elapsed = std::chrono::steady_clock::now() - start;
            MMRPC_CHECK(outcome->callback_count.load() == 1);
            MMRPC_CHECK(outcome->code == StatusCode::kUnavailable);
            MMRPC_CHECK(elapsed < 150ms);
        }
        {
            auto outcome = std::make_shared<AsyncOutcome>();
            const auto start = std::chrono::steady_clock::now();
            mmrpc::rpc::RpcCallOptions options;
            options.idempotent = true;
            (void)orphan->callAsync(
                "TestService", "Ping", "retry-backoff", 3s,
                [outcome](Result<RpcResponse> result) { outcome->record(std::move(result)); },
                options);
            MMRPC_CHECK(outcome->waitUntil(std::chrono::steady_clock::now() + 5s));
            const auto elapsed = std::chrono::steady_clock::now() - start;
            MMRPC_CHECK(outcome->callback_count.load() == 1);
            MMRPC_CHECK(outcome->code == StatusCode::kUnavailable);
            // 首次失败立即发生，随后 2 次重试前分别退避 80ms、160ms。
            MMRPC_CHECK(elapsed >= 200ms);
            MMRPC_CHECK(elapsed < 2500ms);
        }

        // 15c. 退避等待期间取消：立即以 CANCELLED 终结，之后计时器不得再次回调。
        {
            mmrpc::rpc::RpcRetryOptions slow;
            slow.max_attempts = 5;
            slow.initial_delay = 400ms;
            slow.maximum_delay = 400ms;
            slow.multiplier = 1.0;
            MMRPC_CHECK(orphan->setRetryOptions(slow).ok());

            auto outcome = std::make_shared<AsyncOutcome>();
            mmrpc::rpc::RpcCallOptions options;
            options.idempotent = true;
            auto handle = orphan->callAsync(
                "TestService", "Ping", "cancel-in-backoff", 3s,
                [outcome](Result<RpcResponse> result) { outcome->record(std::move(result)); },
                options);
            MMRPC_CHECK(handle.valid());
            std::this_thread::sleep_for(50ms);  // 首次失败已发生，正在退避
            const auto cancel_at = std::chrono::steady_clock::now();
            handle.cancel();
            MMRPC_CHECK(outcome->waitUntil(std::chrono::steady_clock::now() + 2s));
            const auto cancel_elapsed = std::chrono::steady_clock::now() - cancel_at;
            MMRPC_CHECK(outcome->callback_count.load() == 1);
            MMRPC_CHECK(outcome->code == StatusCode::kCancelled);
            MMRPC_CHECK(cancel_elapsed < 300ms);
            std::this_thread::sleep_for(500ms);  // 原退避计时器时刻已过
            MMRPC_CHECK(outcome->callback_count.load() == 1);
        }

        // 15d. 首次尝试被服务端 forceClose（传输层失败），重连后重试成功。
        fixture.channel().disconnect();
        MMRPC_CHECK(fixture.channel().waitUntilDisconnected(5s));
        fixture.channel().setReconnectBackoff(20ms, 100ms, 2.0);
        mmrpc::rpc::RpcRetryOptions across;
        across.max_attempts = 5;
        across.initial_delay = 120ms;
        across.maximum_delay = 400ms;
        across.multiplier = 2.0;
        MMRPC_CHECK(fixture.channel().setRetryOptions(across).ok());
        fixture.channel().connect();
        MMRPC_CHECK(fixture.channel().waitUntilConnected(5s));

        {
            auto outcome = std::make_shared<AsyncOutcome>();
            mmrpc::rpc::RpcCallOptions options;
            options.idempotent = true;
            const auto start = std::chrono::steady_clock::now();
            (void)fixture.channel().callAsync(
                "TestService", "KickOnce", "", 5s,
                [outcome](Result<RpcResponse> result) { outcome->record(std::move(result)); },
                options);
            MMRPC_CHECK(outcome->waitUntil(std::chrono::steady_clock::now() + 6s));
            const auto elapsed = std::chrono::steady_clock::now() - start;
            if (!outcome->ok || outcome->payload != "recovered") {
                std::cerr << "  [15d] retry result ok=" << outcome->ok
                          << " code=" << codeName(outcome->code)
                          << " msg=" << outcome->message << " payload=" << outcome->payload
                          << '\n';
            }
            MMRPC_CHECK(outcome->callback_count.load() == 1);
            MMRPC_CHECK(outcome->ok);
            MMRPC_CHECK(outcome->payload == "recovered");
            MMRPC_CHECK(kick_once_calls->load() == 2);
            MMRPC_CHECK(elapsed >= 80ms);
        }

        // 15e. 同样的传输失败，idempotent=false 时只执行一次且不重试。
        {
            auto outcome = std::make_shared<AsyncOutcome>();
            const auto start = std::chrono::steady_clock::now();
            (void)fixture.channel().callAsync(
                "TestService", "KickAlways", "", 2s,
                [outcome](Result<RpcResponse> result) { outcome->record(std::move(result)); });
            MMRPC_CHECK(outcome->waitUntil(std::chrono::steady_clock::now() + 5s));
            const auto elapsed = std::chrono::steady_clock::now() - start;
            MMRPC_CHECK(outcome->callback_count.load() == 1);
            MMRPC_CHECK(!outcome->ok);
            MMRPC_CHECK(outcome->code == StatusCode::kUnavailable);
            MMRPC_CHECK(kick_non_idempotent_calls->load() == 1);
            MMRPC_CHECK(elapsed < 1s);
        }
    }

    std::cout << "RPC integration test passed\n";
    return EXIT_SUCCESS;
}
