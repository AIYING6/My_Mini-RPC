// RpcServer 优雅排空（GOAWAY）进程内测试：真实 RpcServer + RpcChannel +
// 一条原始 TCP 连接，验证协议层 GOAWAY 与服务端/客户端排空语义。
//
// 覆盖：
//   - 在途调用在 drain 期间正常完成并收到响应；
//   - 所有存活连接都收到 GOAWAY 帧（真实客户端 draining() 置位 + 原始 socket 读到帧）；
//   - GOAWAY 之后到达服务端的新 REQUEST 被拒绝为 UNAVAILABLE（不是直接丢弃/断连）；
//   - 客户端在 draining 期间的新同步调用立即 UNAVAILABLE（不排队到 deadline）；
//   - 排空完成后连接关闭，drain() 报告 completed=true；
//   - 超时路径：drain(timeout) 返回 completed=false + 剩余计数，协作式取消 handler，
//     强制关闭连接，客户端 pending 终结为 UNAVAILABLE。
//
// 线程模型：主线程调用 drain()/call()；server_thread_ 跑 RpcServer base loop；
// client_thread_ 跑 RpcChannel loop。

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <latch>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include "mmrpc/base/result.h"
#include "mmrpc/base/status.h"
#include "mmrpc/net/buffer.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/event_loop_thread.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/rpc/metadata_codec.h"
#include "mmrpc/rpc/rpc_channel.h"
#include "mmrpc/rpc/rpc_codec.h"
#include "mmrpc/rpc/rpc_server.h"
#include "test_support.h"

namespace {

using namespace std::chrono_literals;
using mmrpc::base::Result;
using mmrpc::base::Status;
using mmrpc::base::StatusCode;
using mmrpc::net::Buffer;
using mmrpc::net::EventLoop;
using mmrpc::net::EventLoopThread;
using mmrpc::net::InetAddress;
using mmrpc::rpc::RpcCallOptions;
using mmrpc::rpc::RpcChannel;
using mmrpc::rpc::RpcCodec;
using mmrpc::rpc::RpcFrame;
using mmrpc::rpc::RpcRequestContext;
using mmrpc::rpc::RpcResponse;
using mmrpc::rpc::RpcServer;

constexpr std::uint16_t kGracefulPort = 18924;
constexpr std::uint16_t kTimeoutPort = 18925;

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

// 每个测试用例一个独立 Fixture，析构顺序 channel -> server(on server loop) -> threads。
class Fixture {
  public:
    explicit Fixture(std::uint16_t port) : port_(port) {
        for (int attempt = 0; attempt < 30; ++attempt) {
            if (portAvailable(port_)) {
                break;
            }
            std::this_thread::sleep_for(1s);
        }
        server_loop_ = server_thread_.startLoop();
        client_loop_ = client_thread_.startLoop();
        server_ = std::make_unique<RpcServer>(server_loop_, InetAddress(port_),
                                              "GracefulShutdownTestServer");
        server_->setThreadCount(1);
        server_->setWorkerThreadCount(4);
        channel_ = RpcChannel::create(client_loop_, InetAddress("127.0.0.1", port_),
                                      "GracefulShutdownTestChannel");
        std::latch started{1};
        server_loop_->queueInLoop([this, &started] {
            server_->start();
            started.count_down();
        });
        started.wait();
    }

    ~Fixture() {
        if (channel_) {
            channel_->disconnect();
        }
        channel_.reset();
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

    [[nodiscard]] RpcServer& server() { return *server_; }
    [[nodiscard]] RpcChannel& channel() { return *channel_; }
    [[nodiscard]] EventLoop& serverLoop() { return *server_loop_; }
    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }

  private:
    std::uint16_t port_;
    EventLoopThread server_thread_{EventLoopThread::ThreadInitCallback{},
                                    "graceful-server"};
    EventLoopThread client_thread_{EventLoopThread::ThreadInitCallback{},
                                    "graceful-client"};
    EventLoop* server_loop_{nullptr};
    EventLoop* client_loop_{nullptr};
    std::unique_ptr<RpcServer> server_;
    std::shared_ptr<RpcChannel> channel_;
};

template <typename Predicate>
bool waitFor(Predicate predicate, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(5ms);
    }
    return predicate();
}

struct AsyncOutcome {
    std::mutex mutex;
    std::condition_variable condition;
    bool ready{false};
    std::atomic_int callback_count{0};
    bool ok{false};
    StatusCode code{StatusCode::kOk};
    std::string payload;
    std::string message;

    void record(Result<RpcResponse> result) {
        callback_count.fetch_add(1);
        {
            std::lock_guard lock(mutex);
            if (result.ok()) {
                ok = true;
                payload = result.value().payload;
            } else {
                ok = false;
                code = result.status().code();
                message = result.status().message();
            }
            ready = true;
        }
        condition.notify_all();
    }

    [[nodiscard]] bool waitUntil(std::chrono::steady_clock::time_point deadline) {
        std::unique_lock lock(mutex);
        return condition.wait_until(lock, deadline, [this] { return ready; });
    }
};

// 原始 TCP 连接上的最小帧读取器：用 RpcCodec 解码服务端发回的帧。
class RawPeer {
  public:
    explicit RawPeer(std::uint16_t port) {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd_ < 0) {
            throw std::runtime_error("RawPeer socket() failed");
        }
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
        address.sin_port = ::htons(port);
        if (::connect(fd_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
            ::close(fd_);
            fd_ = -1;
            throw std::runtime_error("RawPeer connect() failed");
        }
        timeval tv{};
        tv.tv_sec = 3;
        tv.tv_usec = 0;
        (void)::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    }

    ~RawPeer() { close(); }

    void close() {
        if (fd_ >= 0) {
            ::shutdown(fd_, SHUT_RDWR);
            ::close(fd_);
            fd_ = -1;
        }
    }

    RawPeer(const RawPeer&) = delete;
    RawPeer& operator=(const RawPeer&) = delete;

    bool sendFrame(const RpcFrame& frame) {
        auto encoded = codec_.encode(frame);
        if (!encoded.ok()) {
            return false;
        }
        const std::string& bytes = encoded.value();
        std::size_t sent = 0;
        while (sent < bytes.size()) {
            const ssize_t n = ::send(fd_, bytes.data() + sent, bytes.size() - sent, 0);
            if (n <= 0) {
                return false;
            }
            sent += static_cast<std::size_t>(n);
        }
        return true;
    }

    // 读取下一个完整帧；EOF/超时/解码失败返回 false。
    bool readFrame(RpcFrame* out) {
        const auto deadline = std::chrono::steady_clock::now() + 3s;
        std::string pending;
        while (true) {
            auto decoded = codec_.tryDecode(&buffer_);
            if (!decoded.ok()) {
                return false;
            }
            if (decoded.value().state == mmrpc::rpc::DecodeState::kFrameReady) {
                *out = std::move(*decoded.value().frame);
                return true;
            }
            if (std::chrono::steady_clock::now() >= deadline) {
                return false;
            }
            char chunk[1024];
            const ssize_t n = ::recv(fd_, chunk, sizeof(chunk), 0);
            if (n <= 0) {
                return false;
            }
            pending.assign(chunk, static_cast<std::size_t>(n));
            buffer_.append(pending);
        }
    }

  private:
    int fd_{-1};
    RpcCodec codec_;
    Buffer buffer_;
};

// 服务端 Sleeper：睡 payload 毫秒，期间轮询取消；返回 "slept:<ms>"。
struct SleepState {
    std::atomic_int entered{0};
    std::atomic_bool cancelled{false};
};

Result<std::string> sleepHandler(std::shared_ptr<SleepState> state,
                                 std::string_view payload,
                                 const RpcRequestContext& context) {
    state->entered.fetch_add(1);
    int milliseconds = 0;
    try {
        milliseconds = std::stoi(std::string(payload));
    } catch (const std::exception&) {
        return Status(StatusCode::kInvalidArgument, "Sleeper payload must be ms");
    }
    const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(milliseconds);
    while (std::chrono::steady_clock::now() < until) {
        if (context.isCancellationRequested()) {
            state->cancelled.store(true);
            return Status(StatusCode::kCancelled, "Sleeper observed cancellation");
        }
        std::this_thread::sleep_for(5ms);
    }
    if (context.isCancellationRequested()) {
        state->cancelled.store(true);
        return Status(StatusCode::kCancelled, "Sleeper observed cancellation");
    }
    return "slept:" + std::string(payload);
}

}  // namespace

MMRPC_TEST_CASE("drain sends GOAWAY, finishes in-flight call, rejects new calls and closes") {
    Fixture fixture(kGracefulPort);
    auto state = std::make_shared<SleepState>();

    auto status = fixture.server().registerMethod(
        "ShutdownService", "Echo",
        [](std::string_view payload, const RpcRequestContext&) -> Result<std::string> {
            return "echo:" + std::string(payload);
        });
    MMRPC_TEST_EXPECT_TRUE(status.ok());
    status = fixture.server().registerMethod(
        "ShutdownService", "Sleeper",
        [state](std::string_view payload, const RpcRequestContext& context) {
            return sleepHandler(state, payload, context);
        });
    MMRPC_TEST_EXPECT_TRUE(status.ok());

    fixture.channel().setReconnectBackoff(300ms, 800ms, 2.0);
    fixture.channel().connect();
    MMRPC_TEST_EXPECT_TRUE(fixture.channel().waitUntilConnected(3s));
    MMRPC_TEST_EXPECT_FALSE(fixture.channel().draining());
    MMRPC_TEST_EXPECT_TRUE(waitFor(
        [&fixture] { return fixture.server().connectionCount() == 1U; }, 2s));

    // 额外原始连接：drain 时也应收到 GOAWAY；之后由它发送“GOAWAY 后新请求”
    // 触发服务端 handleRequest 的 draining 拒绝路径。
    RawPeer raw(fixture.port());
    MMRPC_TEST_EXPECT_TRUE(waitFor(
        [&fixture] { return fixture.server().connectionCount() == 2U; }, 2s));

    // 在途调用：Sleeper 350ms；结果必须在 drain 期间正常返回。
    auto outcome = std::make_shared<AsyncOutcome>();
    (void)fixture.channel().callAsync(
        "ShutdownService", "Sleeper", "350", 5s,
        [outcome](Result<RpcResponse> result) { outcome->record(std::move(result)); });
    MMRPC_TEST_EXPECT_TRUE(waitFor([state] { return state->entered.load() >= 1; }, 2s));

    // 后台线程调用 drain(5s)：发起 GOAWAY 并等待排空完成。
    RpcServer::DrainReport report;
    std::thread drainer([&fixture, &report] {
        report = fixture.server().drain(5s);
    });

    // 客户端收到 GOAWAY：draining() 置位，新同步调用立即 UNAVAILABLE 而不是排队。
    MMRPC_TEST_EXPECT_TRUE(waitFor([&fixture] { return fixture.channel().draining(); }, 2s));
    {
        const auto started = std::chrono::steady_clock::now();
        auto rejected = fixture.channel().call("ShutdownService", "Echo", "late", 2s);
        const auto elapsed = std::chrono::steady_clock::now() - started;
        MMRPC_TEST_EXPECT_FALSE(rejected.ok());
        if (!rejected.ok()) {
            MMRPC_TEST_EXPECT_EQ(rejected.status().code(), StatusCode::kUnavailable);
            MMRPC_TEST_EXPECT_TRUE(rejected.status().message().find("draining") !=
                                  std::string::npos);
        }
        MMRPC_TEST_EXPECT_TRUE(elapsed < 500ms);
    }
    {
        // 异步调用在 draining 期间也在发送前快速失败。
        auto late_async = std::make_shared<AsyncOutcome>();
        (void)fixture.channel().callAsync(
            "ShutdownService", "Echo", "late-async", 2s,
            [late_async](Result<RpcResponse> result) { late_async->record(std::move(result)); });
        MMRPC_TEST_EXPECT_TRUE(late_async->waitUntil(std::chrono::steady_clock::now() + 2s));
        MMRPC_TEST_EXPECT_TRUE(late_async->callback_count.load() == 1);
        MMRPC_TEST_EXPECT_FALSE(late_async->ok);
        MMRPC_TEST_EXPECT_EQ(late_async->code, StatusCode::kUnavailable);
    }

    // 原始连接：第一帧是 GOAWAY；随后发送一个合法 REQUEST，应收到
    // RESPONSE(kUnavailable, "Server is draining...") 而不是被静默丢弃或断连。
    {
        RpcFrame goaway;
        MMRPC_TEST_EXPECT_TRUE(raw.readFrame(&goaway));
        MMRPC_TEST_EXPECT_EQ(static_cast<std::uint8_t>(goaway.frame_type),
                            static_cast<std::uint8_t>(mmrpc::rpc::FrameType::kGoAway));
        MMRPC_TEST_EXPECT_EQ(goaway.request_id, static_cast<std::uint64_t>(0));

        RpcFrame request;
        request.frame_type = mmrpc::rpc::FrameType::kRequest;
        request.request_id = 77U;
        mmrpc::rpc::RequestMeta metadata;
        metadata.service = "ShutdownService";
        metadata.method = "Echo";
        metadata.remaining_timeout_ms = 1000U;
        auto encoded_meta = mmrpc::rpc::MetadataCodec::encodeRequest(metadata);
        MMRPC_TEST_EXPECT_TRUE(encoded_meta.ok());
        request.metadata = encoded_meta.value();
        request.payload = "after-goaway";
        MMRPC_TEST_EXPECT_TRUE(raw.sendFrame(request));

        RpcFrame response;
        MMRPC_TEST_EXPECT_TRUE(raw.readFrame(&response));
        MMRPC_TEST_EXPECT_EQ(static_cast<std::uint8_t>(response.frame_type),
                            static_cast<std::uint8_t>(mmrpc::rpc::FrameType::kResponse));
        MMRPC_TEST_EXPECT_EQ(response.request_id, static_cast<std::uint64_t>(77));
        auto decoded = mmrpc::rpc::MetadataCodec::decodeResponse(response.metadata);
        MMRPC_TEST_EXPECT_TRUE(decoded.ok());
        if (decoded.ok()) {
            MMRPC_TEST_EXPECT_EQ(decoded.value().status_code, StatusCode::kUnavailable);
            MMRPC_TEST_EXPECT_TRUE(decoded.value().error_message.find("draining") !=
                                  std::string::npos);
        }
        // 原始对端不参与应用层重连：读完 GOAWAY 与拒绝响应后主动关闭，
        // 让服务端看到 EOF 并在排空完成后结束连接。
        raw.close();
    }

    // 在途 Sleeper 正常完成并收到响应（GOAWAY 不打断已受理调用）。
    MMRPC_TEST_EXPECT_TRUE(outcome->waitUntil(std::chrono::steady_clock::now() + 5s));
    MMRPC_TEST_EXPECT_EQ(outcome->callback_count.load(), 1);
    if (!outcome->ok || outcome->payload != "slept:350") {
        std::cerr << "  [graceful] in-flight outcome ok=" << outcome->ok
                  << " code=" << mmrpc::base::statusCodeName(outcome->code)
                  << " msg=" << outcome->message << " payload=" << outcome->payload << '\n';
    }
    MMRPC_TEST_EXPECT_TRUE(outcome->ok);
    MMRPC_TEST_EXPECT_EQ(outcome->payload, std::string("slept:350"));

    // 排空后监听已关闭：主动断开客户端以停止自动重连探测。
    fixture.channel().disconnect();
    drainer.join();
    MMRPC_TEST_EXPECT_TRUE(report.completed);
    MMRPC_TEST_EXPECT_EQ(report.remaining_calls, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_EQ(report.remaining_connections, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_TRUE(report.elapsed >= 100ms);
    MMRPC_TEST_EXPECT_TRUE(fixture.server().draining());
    MMRPC_TEST_EXPECT_TRUE(waitFor(
        [&fixture] { return fixture.server().connectionCount() == 0U; }, 2s));
    MMRPC_TEST_EXPECT_TRUE(fixture.channel().waitUntilDisconnected(3s));
}

MMRPC_TEST_CASE("drain timeout cancels handlers and force-closes remaining connections") {
    Fixture fixture(kTimeoutPort);
    auto state = std::make_shared<SleepState>();

    auto status = fixture.server().registerMethod(
        "ShutdownService", "Sleeper",
        [state](std::string_view payload, const RpcRequestContext& context) {
            return sleepHandler(state, payload, context);
        });
    MMRPC_TEST_EXPECT_TRUE(status.ok());

    fixture.channel().setReconnectBackoff(200ms, 400ms, 2.0);
    fixture.channel().connect();
    MMRPC_TEST_EXPECT_TRUE(fixture.channel().waitUntilConnected(3s));

    auto outcome = std::make_shared<AsyncOutcome>();
    (void)fixture.channel().callAsync(
        "ShutdownService", "Sleeper", "5000", 10s,
        [outcome](Result<RpcResponse> result) { outcome->record(std::move(result)); });
    MMRPC_TEST_EXPECT_TRUE(waitFor([state] { return state->entered.load() >= 1; }, 2s));

    const auto started = std::chrono::steady_clock::now();
    const auto report = fixture.server().drain(200ms);
    const auto elapsed = std::chrono::steady_clock::now() - started;
    MMRPC_TEST_EXPECT_FALSE(report.completed);
    MMRPC_TEST_EXPECT_TRUE(report.remaining_calls >= 1U);
    MMRPC_TEST_EXPECT_TRUE(report.remaining_connections >= 1U);
    MMRPC_TEST_EXPECT_TRUE(elapsed >= 150ms);
    MMRPC_TEST_EXPECT_TRUE(elapsed < 2s);

    // 超时后服务端协作式取消 handler，并强制关闭连接。
    MMRPC_TEST_EXPECT_TRUE(waitFor([state] { return state->cancelled.load(); }, 3s));
    MMRPC_TEST_EXPECT_TRUE(outcome->waitUntil(std::chrono::steady_clock::now() + 3s));
    MMRPC_TEST_EXPECT_EQ(outcome->callback_count.load(), 1);
    MMRPC_TEST_EXPECT_FALSE(outcome->ok);
    MMRPC_TEST_EXPECT_EQ(outcome->code, StatusCode::kUnavailable);
    MMRPC_TEST_EXPECT_TRUE(waitFor(
        [&fixture] { return fixture.server().connectionCount() == 0U; }, 3s));
}

MMRPC_TEST_MAIN()
