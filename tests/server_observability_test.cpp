// 服务端可观测与管理端点测试：
//   - RpcServer::stats() 的按方法 calls/errors/延迟直方图；
//   - Prometheus 文本 /metrics 的计数、标签、直方图累计桶与 +Inf 桶；
//   - 最小 HTTP 管理端点 /readyz、/status、404、405、400 与 query 剥离；
//   - 排空期间管理端口保持可达且 /readyz 翻转为 503、draining gauge 为 1。
//
// 管理端口与 RPC 端口分离（18931 / 18932）。

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include "mmrpc/base/result.h"
#include "mmrpc/base/status.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/event_loop_thread.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/rpc/rpc_channel.h"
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
using mmrpc::rpc::RpcChannel;
using mmrpc::rpc::RpcRequestContext;
using mmrpc::rpc::RpcResponse;
using mmrpc::rpc::RpcServer;

constexpr std::uint16_t kRpcPort = 18931;
constexpr std::uint16_t kAdminPort = 18932;

struct HttpReply {
    int status_code{0};
    std::string raw;
    std::string body;
};

std::optional<HttpReply> rawHttp(std::uint16_t port, const std::string& request) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return std::nullopt;
    }
    timeval timeout{};
    timeout.tv_sec = 3;
    (void)::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    (void)::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
    address.sin_port = ::htons(port);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
        ::close(fd);
        return std::nullopt;
    }
    std::size_t sent = 0;
    while (sent < request.size()) {
        const ssize_t bytes =
            ::send(fd, request.data() + sent, request.size() - sent, MSG_NOSIGNAL);
        if (bytes <= 0) {
            ::close(fd);
            return std::nullopt;
        }
        sent += static_cast<std::size_t>(bytes);
    }

    std::string raw;
    char buffer[4096];
    while (true) {
        const ssize_t bytes = ::recv(fd, buffer, sizeof(buffer), 0);
        if (bytes <= 0) {
            break;
        }
        raw.append(buffer, static_cast<std::size_t>(bytes));
    }
    ::close(fd);

    HttpReply reply;
    reply.raw = raw;
    const auto line_end = raw.find("\r\n");
    if (line_end != std::string::npos) {
        const auto status_start = raw.find(' ');
        if (status_start != std::string::npos) {
            reply.status_code = std::stoi(raw.substr(status_start + 1, 3));
        }
    }
    const auto header_end = raw.find("\r\n\r\n");
    if (header_end != std::string::npos) {
        reply.body = raw.substr(header_end + 4);
    }
    return reply;
}

std::optional<HttpReply> httpGet(std::uint16_t port, const std::string& path) {
    return rawHttp(port, "GET " + path + " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n");
}

bool expectContains(const std::string& haystack, const std::string& needle) {
    if (haystack.find(needle) == std::string::npos) {
        std::cerr << "  missing substring: [" << needle << "]\n--- document ---\n"
                  << haystack << "\n----------------\n";
        return false;
    }
    return true;
}

class Fixture {
  public:
    Fixture()
        : server_thread_(EventLoopThread::ThreadInitCallback{}, "obs-server"),
          client_thread_(EventLoopThread::ThreadInitCallback{}, "obs-client") {
        server_loop_ = server_thread_.startLoop();
        client_loop_ = client_thread_.startLoop();
        server_ = std::make_unique<RpcServer>(server_loop_, InetAddress(kRpcPort),
                                              "ObservabilityTestServer");
        server_->setThreadCount(1);
        server_->setWorkerThreadCount(4);
        server_->setAdminPort(kAdminPort);

        auto status = server_->registerMethod(
            "Obs", "Echo",
            [](std::string_view payload, const RpcRequestContext&) -> Result<std::string> {
                return "echo:" + std::string(payload);
            });
        if (!status.ok()) {
            throw std::runtime_error("register Echo failed: " + status.message());
        }
        status = server_->registerMethod(
            "Obs", "Fail",
            [](std::string_view, const RpcRequestContext&) -> Result<std::string> {
                return Status(StatusCode::kInternal, "boom");
            });
        if (!status.ok()) {
            throw std::runtime_error("register Fail failed: " + status.message());
        }
        status = server_->registerMethod(
            "Obs", "Sleep",
            [](std::string_view payload, const RpcRequestContext& context) -> Result<std::string> {
                const auto duration = std::chrono::milliseconds(std::stoi(std::string(payload)));
                const auto deadline = std::chrono::steady_clock::now() + duration;
                while (std::chrono::steady_clock::now() < deadline) {
                    if (context.isCancellationRequested()) {
                        return Status(StatusCode::kCancelled, "sleep cancelled");
                    }
                    std::this_thread::sleep_for(5ms);
                }
                return "slept:" + std::string(payload);
            });
        if (!status.ok()) {
            throw std::runtime_error("register Sleep failed: " + status.message());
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
    [[nodiscard]] RpcServer& server() { return *server_; }

  private:
    EventLoopThread server_thread_;
    EventLoopThread client_thread_;
    EventLoop* server_loop_{nullptr};
    EventLoop* client_loop_{nullptr};
    std::unique_ptr<RpcServer> server_;
};

Fixture& fixture() {
    static Fixture instance;
    return instance;
}

bool waitFor(const std::function<bool()>& predicate, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(5ms);
    }
    return predicate();
}

}  // namespace

MMRPC_TEST_CASE("admin endpoint serves readyz, metrics and status") {
    MMRPC_TEST_EXPECT_EQ(fixture().server().adminPort(), kAdminPort);
    auto channel = RpcChannel::create(&fixture().clientLoop(), InetAddress("127.0.0.1", kRpcPort),
                                      "ObservabilityChannel");
    channel->connect();
    MMRPC_TEST_EXPECT_TRUE(channel->waitUntilConnected(5s));

    // 空指标形态。
    auto ready = httpGet(kAdminPort, "/readyz");
    MMRPC_TEST_EXPECT_TRUE(ready.has_value());
    if (ready) {
        MMRPC_TEST_EXPECT_EQ(ready->status_code, 200);
        MMRPC_TEST_EXPECT_EQ(ready->body, std::string("ready\n"));
    }

    auto echoed = channel->call("Obs", "Echo", "one", 2s);
    MMRPC_TEST_EXPECT_TRUE(echoed.ok());
    echoed = channel->call("Obs", "Echo", "two", 2s);
    MMRPC_TEST_EXPECT_TRUE(echoed.ok());
    auto failed = channel->call("Obs", "Fail", "", 2s);
    MMRPC_TEST_EXPECT_FALSE(failed.ok());
    if (!failed.ok()) {
        MMRPC_TEST_EXPECT_EQ(failed.status().code(), StatusCode::kInternal);
    }

    // 进程内 stats()。
    const auto stats = fixture().server().stats();
    MMRPC_TEST_EXPECT_EQ(stats.total_calls, static_cast<std::uint64_t>(3));
    MMRPC_TEST_EXPECT_EQ(stats.total_errors, static_cast<std::uint64_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.rejected_draining, static_cast<std::uint64_t>(0));
    MMRPC_TEST_EXPECT_EQ(stats.rejected_overloaded, static_cast<std::uint64_t>(0));
    MMRPC_TEST_EXPECT_FALSE(stats.draining);
    MMRPC_TEST_EXPECT_EQ(stats.active_calls, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_TRUE(stats.live_connections >= 1U);
    MMRPC_TEST_EXPECT_EQ(stats.methods.size(), static_cast<std::size_t>(2));
    if (stats.methods.size() == 2U) {
        MMRPC_TEST_EXPECT_EQ(stats.methods[0].service, std::string("Obs"));
        MMRPC_TEST_EXPECT_EQ(stats.methods[0].method, std::string("Echo"));
        MMRPC_TEST_EXPECT_EQ(stats.methods[0].calls, static_cast<std::uint64_t>(2));
        MMRPC_TEST_EXPECT_EQ(stats.methods[0].errors, static_cast<std::uint64_t>(0));
        MMRPC_TEST_EXPECT_EQ(stats.methods[0].latency.count, static_cast<std::uint64_t>(2));
        MMRPC_TEST_EXPECT_EQ(stats.methods[1].method, std::string("Fail"));
        MMRPC_TEST_EXPECT_EQ(stats.methods[1].calls, static_cast<std::uint64_t>(1));
        MMRPC_TEST_EXPECT_EQ(stats.methods[1].errors, static_cast<std::uint64_t>(1));
        MMRPC_TEST_EXPECT_EQ(stats.methods[1].latency.count, static_cast<std::uint64_t>(1));
    }

    // /metrics：Prometheus 文本。
    auto metrics = httpGet(kAdminPort, "/metrics?debug=1");
    MMRPC_TEST_EXPECT_TRUE(metrics.has_value());
    if (metrics) {
        MMRPC_TEST_EXPECT_EQ(metrics->status_code, 200);
        MMRPC_TEST_EXPECT_TRUE(expectContains(metrics->raw, "Content-Type: text/plain; version=0.0.4"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(metrics->body, "mmrpc_rpc_calls_total 3\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(metrics->body, "mmrpc_rpc_errors_total 1\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(
            metrics->body, "mmrpc_rpc_rejected_total{reason=\"draining\"} 0\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(
            metrics->body, "mmrpc_rpc_rejected_total{reason=\"overloaded\"} 0\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(metrics->body, "mmrpc_rpc_active_calls 0\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(metrics->body, "mmrpc_rpc_connections 1\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(metrics->body, "mmrpc_rpc_draining 0\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(metrics->body, "mmrpc_rpc_read_pauses 0\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(
            metrics->body, "mmrpc_rpc_method_calls_total{service=\"Obs\",method=\"Echo\"} 2\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(
            metrics->body, "mmrpc_rpc_method_errors_total{service=\"Obs\",method=\"Fail\"} 1\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(
            metrics->body,
            "mmrpc_rpc_method_latency_seconds_bucket{service=\"Obs\",method=\"Echo\",le=\"+Inf\"} 2\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(
            metrics->body,
            "mmrpc_rpc_method_latency_seconds_count{service=\"Obs\",method=\"Echo\"} 2\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(
            metrics->body, "mmrpc_rpc_method_latency_seconds_sum{service=\"Obs\",method=\"Echo\"} "));
    }

    // /status：JSON 摘要。
    auto status = httpGet(kAdminPort, "/status");
    MMRPC_TEST_EXPECT_TRUE(status.has_value());
    if (status) {
        MMRPC_TEST_EXPECT_EQ(status->status_code, 200);
        MMRPC_TEST_EXPECT_TRUE(expectContains(status->raw, "Content-Type: application/json"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(status->body, "\"ready\":true"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(status->body, "\"draining\":false"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(status->body, "\"total_calls\":3"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(status->body, "\"total_errors\":1"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(status->body, "\"method\":\"Echo\""));
    }

    // 错误路径：404 / 405 / 400。
    auto missing = httpGet(kAdminPort, "/nope");
    MMRPC_TEST_EXPECT_TRUE(missing.has_value());
    if (missing) {
        MMRPC_TEST_EXPECT_EQ(missing->status_code, 404);
    }
    auto post = rawHttp(kAdminPort, "POST /metrics HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n");
    MMRPC_TEST_EXPECT_TRUE(post.has_value());
    if (post) {
        MMRPC_TEST_EXPECT_EQ(post->status_code, 405);
    }
    auto malformed = rawHttp(kAdminPort, "GARBAGE\r\n\r\n");
    MMRPC_TEST_EXPECT_TRUE(malformed.has_value());
    if (malformed) {
        MMRPC_TEST_EXPECT_EQ(malformed->status_code, 400);
    }

    channel->disconnect();
    channel.reset();
}

MMRPC_TEST_CASE("readyz flips to 503 during drain while admin port stays reachable") {
    auto channel = RpcChannel::create(&fixture().clientLoop(), InetAddress("127.0.0.1", kRpcPort),
                                      "DrainObservabilityChannel");
    channel->setReconnectBackoff(1h, 1h, 1.0);
    channel->connect();
    MMRPC_TEST_EXPECT_TRUE(channel->waitUntilConnected(5s));

    std::optional<Result<RpcResponse>> inflight;
    std::thread caller([&channel, &inflight] {
        inflight.emplace(channel->call("Obs", "Sleep", "200", 3s));
    });
    MMRPC_TEST_EXPECT_TRUE(waitFor([] { return fixture().server().activeCallCount() == 1U; },
                                  2s));

    RpcServer::DrainReport report;
    std::thread drainer([&report] { report = fixture().server().drain(3s); });
    MMRPC_TEST_EXPECT_TRUE(waitFor([] { return fixture().server().draining(); }, 2s));

    // 排空进行中：RPC 监听已关，但管理端口仍可访问，就绪探针返回 503。
    auto ready = httpGet(kAdminPort, "/readyz");
    MMRPC_TEST_EXPECT_TRUE(ready.has_value());
    if (ready) {
        MMRPC_TEST_EXPECT_EQ(ready->status_code, 503);
        MMRPC_TEST_EXPECT_EQ(ready->body, std::string("draining\n"));
    }
    auto metrics = httpGet(kAdminPort, "/metrics");
    MMRPC_TEST_EXPECT_TRUE(metrics.has_value());
    if (metrics) {
        MMRPC_TEST_EXPECT_EQ(metrics->status_code, 200);
        MMRPC_TEST_EXPECT_TRUE(expectContains(metrics->body, "mmrpc_rpc_draining 1\n"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(metrics->body, "mmrpc_rpc_active_calls 1\n"));
    }
    auto status = httpGet(kAdminPort, "/status");
    MMRPC_TEST_EXPECT_TRUE(status.has_value());
    if (status) {
        MMRPC_TEST_EXPECT_EQ(status->status_code, 200);
        MMRPC_TEST_EXPECT_TRUE(expectContains(status->body, "\"ready\":false"));
        MMRPC_TEST_EXPECT_TRUE(expectContains(status->body, "\"draining\":true"));
    }

    caller.join();
    MMRPC_TEST_EXPECT_TRUE(inflight.has_value() && inflight->ok());
    if (inflight.has_value() && inflight->ok()) {
        MMRPC_TEST_EXPECT_EQ(inflight->value().payload, std::string("slept:200"));
    }
    channel->disconnect();
    drainer.join();
    MMRPC_TEST_EXPECT_TRUE(report.completed);
    MMRPC_TEST_EXPECT_EQ(report.remaining_calls, static_cast<std::size_t>(0));
    MMRPC_TEST_EXPECT_EQ(report.remaining_connections, static_cast<std::size_t>(0));

    // 排空完成后 server 仍存活并保持 draining：探针继续返回 503 直到进程退出。
    auto ready_after = httpGet(kAdminPort, "/readyz");
    MMRPC_TEST_EXPECT_TRUE(ready_after.has_value());
    if (ready_after) {
        MMRPC_TEST_EXPECT_EQ(ready_after->status_code, 503);
    }
    channel.reset();
}

MMRPC_TEST_MAIN()
