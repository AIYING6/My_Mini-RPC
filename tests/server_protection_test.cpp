// 服务端保护机制测试：
//   - RpcServer::setMaxConcurrentCalls：超过并发上限的新请求不入队、立即返回
//     RESOURCE_EXHAUSTED 并计入 rejected_overloaded；在途调用完成后恢复接收；
//   - TcpServer/TcpConnection 高水位背压：客户端不读响应导致服务端待发送缓冲
//     越过 high water mark 时暂停读取（read_pauses 计数增长），客户端恢复读取后
//     输出排空、自动恢复读取，全部请求最终都收到响应。
//
// 两个用例各自独立的 RpcServer（端口 18940 / 18941）。

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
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

constexpr std::uint16_t kOverloadPort = 18940;
constexpr std::uint16_t kBackpressurePort = 18941;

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

class ServerFixture {
  public:
    ServerFixture(std::uint16_t port, std::string name, std::size_t worker_threads,
                  std::size_t high_water_mark)
        : server_thread_(EventLoopThread::ThreadInitCallback{}, name + "-server"),
          client_thread_(EventLoopThread::ThreadInitCallback{}, name + "-client") {
        server_loop_ = server_thread_.startLoop();
        client_loop_ = client_thread_.startLoop();
        server_ = std::make_unique<RpcServer>(server_loop_, InetAddress(port), name);
        server_->setThreadCount(1);
        server_->setWorkerThreadCount(worker_threads);
        if (high_water_mark > 0U) {
            server_->setConnectionHighWaterMark(high_water_mark);
        }

        auto status = server_->registerMethod(
            "Prot", "Echo",
            [](std::string_view payload, const RpcRequestContext&) -> Result<std::string> {
                return std::string(payload);
            });
        if (!status.ok()) {
            throw std::runtime_error("register Echo failed: " + status.message());
        }
        status = server_->registerMethod(
            "Prot", "Sleep",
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

    ~ServerFixture() {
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

    ServerFixture(const ServerFixture&) = delete;
    ServerFixture& operator=(const ServerFixture&) = delete;

    [[nodiscard]] RpcServer& server() { return *server_; }
    [[nodiscard]] EventLoop& clientLoop() { return *client_loop_; }

  private:
    EventLoopThread server_thread_;
    EventLoopThread client_thread_;
    EventLoop* server_loop_{nullptr};
    EventLoop* client_loop_{nullptr};
    std::unique_ptr<RpcServer> server_;
};

}  // namespace

MMRPC_TEST_CASE("max concurrent calls rejects excess requests fast and recovers") {
    static ServerFixture fixture(kOverloadPort, "OverloadTestServer", 4U, 0U);
    auto& server = fixture.server();
    server.setMaxConcurrentCalls(2U);
    MMRPC_TEST_EXPECT_EQ(server.maxConcurrentCalls(), static_cast<std::size_t>(2));

    auto channel = RpcChannel::create(&fixture.clientLoop(),
                                      InetAddress("127.0.0.1", kOverloadPort),
                                      "OverloadChannel");
    channel->connect();
    MMRPC_TEST_EXPECT_TRUE(channel->waitUntilConnected(5s));

    std::optional<Result<RpcResponse>> held[2];
    std::thread first([&] {
        held[0].emplace(channel->call("Prot", "Sleep", "300", 3s));
    });
    std::thread second([&] {
        held[1].emplace(channel->call("Prot", "Sleep", "300", 3s));
    });
    MMRPC_TEST_EXPECT_TRUE(waitFor([&server] { return server.activeCallCount() == 2U; }, 2s));

    // 上限已满：第三个请求立即被拒绝，不等待 worker。
    const auto rejected_at = std::chrono::steady_clock::now();
    auto rejected = channel->call("Prot", "Echo", "third", 2s);
    const auto rejected_elapsed = std::chrono::steady_clock::now() - rejected_at;
    MMRPC_TEST_EXPECT_FALSE(rejected.ok());
    if (!rejected.ok()) {
        MMRPC_TEST_EXPECT_EQ(rejected.status().code(), StatusCode::kResourceExhausted);
        MMRPC_TEST_EXPECT_TRUE(rejected.status().message().find("overloaded") !=
                              std::string_view::npos);
    }
    MMRPC_TEST_EXPECT_TRUE(rejected_elapsed < 200ms);

    auto stats = server.stats();
    MMRPC_TEST_EXPECT_EQ(stats.rejected_overloaded, static_cast<std::uint64_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.active_calls, static_cast<std::size_t>(2));
    // 调用计数在终态记录：两个在途调用尚未完成，因此当前 total_calls 仍为 0。
    MMRPC_TEST_EXPECT_EQ(stats.total_calls, static_cast<std::uint64_t>(0));

    first.join();
    second.join();
    MMRPC_TEST_EXPECT_TRUE(held[0].has_value() && held[0]->ok());
    MMRPC_TEST_EXPECT_TRUE(held[1].has_value() && held[1]->ok());
    if (held[0].has_value() && held[0]->ok()) {
        MMRPC_TEST_EXPECT_EQ(held[0]->value().payload, std::string("slept:300"));
    }
    MMRPC_TEST_EXPECT_TRUE(waitFor([&server] { return server.activeCallCount() == 0U; }, 2s));

    // 释放并发槽后新调用恢复正常，同时被拒绝的请求不计入总调用数。
    auto echoed = channel->call("Prot", "Echo", "after", 2s);
    MMRPC_TEST_EXPECT_TRUE(echoed.ok());
    if (echoed.ok()) {
        MMRPC_TEST_EXPECT_EQ(echoed.value().payload, std::string("after"));
    }
    stats = server.stats();
    MMRPC_TEST_EXPECT_EQ(stats.total_calls, static_cast<std::uint64_t>(3));
    MMRPC_TEST_EXPECT_EQ(stats.rejected_overloaded, static_cast<std::uint64_t>(1));
    MMRPC_TEST_EXPECT_EQ(stats.active_calls, static_cast<std::size_t>(0));

    // 运行时上限可调整：0 表示取消限制。
    server.setMaxConcurrentCalls(0U);
    MMRPC_TEST_EXPECT_EQ(server.maxConcurrentCalls(), static_cast<std::size_t>(0));

    channel->disconnect();
    (void)channel->waitUntilDisconnected(5s);
    channel.reset();
}

MMRPC_TEST_CASE("output high water mark pauses reading and resumes after drain") {
    // 内核回环发送缓冲可吸收约 1.8 MiB；总响应量取 ~4 MiB 才能在用户态输出缓冲
    // 稳定触发高水位（与真实环境一致：先填满内核 sndbuf，再堆积到应用缓冲）。
    constexpr std::size_t kRequests = 500U;
    constexpr std::size_t kPayloadBytes = 8192U;
    static ServerFixture fixture(kBackpressurePort, "BackpressureTestServer", 4U, 4096U);
    auto& server = fixture.server();

    RpcCodec codec;
    const auto buildRequest = [&codec](std::uint64_t request_id, char fill) -> std::string {
        mmrpc::rpc::RequestMeta meta;
        meta.service = "Prot";
        meta.method = "Echo";
        meta.remaining_timeout_ms = 15000U;
        meta.caller = "raw-peer";
        meta.idempotent = false;
        auto encoded_meta = mmrpc::rpc::MetadataCodec::encodeRequest(meta);
        if (!encoded_meta.ok()) {
            throw std::runtime_error("encodeRequest failed: " + encoded_meta.status().toString());
        }
        RpcFrame frame;
        frame.frame_type = mmrpc::rpc::FrameType::kRequest;
        frame.request_id = request_id;
        frame.metadata = std::move(encoded_meta).value();
        frame.payload = std::string(kPayloadBytes, fill);
        auto encoded_frame = codec.encode(frame);
        if (!encoded_frame.ok()) {
            throw std::runtime_error("encode failed: " + encoded_frame.status().toString());
        }
        return encoded_frame.value();
    };

    std::vector<std::string> frames;
    frames.reserve(kRequests);
    for (std::size_t index = 0; index < kRequests; ++index) {
        frames.push_back(buildRequest(index + 1U, static_cast<char>('a' + (index % 26U))));
    }

    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    MMRPC_TEST_EXPECT_TRUE(fd >= 0);
    if (fd < 0) {
        return;
    }
    // 小接收窗口：让服务端未读响应的发送缓冲迅速堆积到高水位以上。
    const int receive_buffer = 4096;
    (void)::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &receive_buffer, sizeof(receive_buffer));
    timeval timeout{};
    timeout.tv_sec = 5;
    timeout.tv_usec = 0;
    (void)::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    (void)::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
    address.sin_port = ::htons(kBackpressurePort);
    const bool connected =
        ::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0;
    MMRPC_TEST_EXPECT_TRUE(connected);
    if (!connected) {
        ::close(fd);
        return;
    }

    // 写线程：一次性把 500 个 8 KiB 请求全部写出（可能因服务端暂停读取而阻塞）。
    std::atomic<bool> write_failed{false};
    std::thread writer([fd, &frames, &write_failed] {
        for (const auto& frame : frames) {
            std::size_t sent = 0;
            while (sent < frame.size()) {
                const ssize_t bytes =
                    ::send(fd, frame.data() + sent, frame.size() - sent, MSG_NOSIGNAL);
                if (bytes <= 0) {
                    write_failed.store(true);
                    return;
                }
                sent += static_cast<std::size_t>(bytes);
            }
        }
    });

    // 不读响应，等输出缓冲越过 4 KiB 高水位：read_pauses 应至少加 1。
    MMRPC_TEST_EXPECT_TRUE(waitFor([&server] { return server.stats().read_pauses >= 1U; }, 3s));

    // 恢复读取：输出排空后 TcpConnection 自动恢复读取，最终应收到全部 500 个响应。
    Buffer input;
    std::set<std::uint64_t> response_ids;
    const auto read_deadline = std::chrono::steady_clock::now() + 15s;
    char scratch[65536];
    while (response_ids.size() < kRequests &&
           std::chrono::steady_clock::now() < read_deadline) {
        const ssize_t bytes = ::recv(fd, scratch, sizeof(scratch), 0);
        if (bytes <= 0) {
            break;
        }
        input.append(scratch, static_cast<std::size_t>(bytes));
        while (true) {
            auto decoded = codec.tryDecode(&input);
            if (!decoded.ok()) {
                write_failed.store(true);
                break;
            }
            if (decoded.value().state == mmrpc::rpc::DecodeState::kNeedMoreData) {
                break;
            }
            if (decoded.value().frame->frame_type == mmrpc::rpc::FrameType::kResponse) {
                response_ids.insert(decoded.value().frame->request_id);
            }
        }
    }
    writer.join();
    ::close(fd);

    MMRPC_TEST_EXPECT_FALSE(write_failed.load());
    MMRPC_TEST_EXPECT_EQ(response_ids.size(), kRequests);
    MMRPC_TEST_EXPECT_TRUE(response_ids.count(1U) == 1U);
    MMRPC_TEST_EXPECT_TRUE(response_ids.count(kRequests) == 1U);

    const auto stats = server.stats();
    MMRPC_TEST_EXPECT_EQ(stats.total_calls, static_cast<std::uint64_t>(kRequests));
    MMRPC_TEST_EXPECT_EQ(stats.total_errors, static_cast<std::uint64_t>(0));
    MMRPC_TEST_EXPECT_TRUE(stats.read_pauses >= 1U);
}

MMRPC_TEST_MAIN()
