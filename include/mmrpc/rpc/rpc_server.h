#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "mmrpc/base/cancellation.h"
#include "mmrpc/base/noncopyable.h"
#include "mmrpc/base/worker_pool.h"
#include "mmrpc/net/tcp_server.h"
#include "mmrpc/net/timer.h"
#include "mmrpc/rpc/admin_server.h"
#include "mmrpc/rpc/latency_histogram.h"
#include "mmrpc/rpc/rpc_codec.h"
#include "mmrpc/rpc/rpc_service_registry.h"

namespace mmrpc::net {
class EventLoop;
class InetAddress;
}

namespace mmrpc::rpc {

/**
 * @brief 把 TcpServer、RpcCodec、服务注册表、Worker Pool、Deadline 和协作式取消
 *   组合成真实 RPC 服务端。
 *
 * 线程模型：
 *   - IO EventLoop：解析帧、维护请求状态、发送响应。
 *   - Worker Pool：执行业务 Handler。
 *   - Worker 完成后必须投递回请求连接所属 EventLoop，再进入统一终态。
 */
class RpcServer final : private base::NonCopyable {
  public:
    RpcServer(net::EventLoop* loop, const net::InetAddress& listen_address,
              std::string name, CodecLimits limits = {});
    ~RpcServer();

    void setThreadCount(int thread_count);
    void setWorkerThreadCount(std::size_t thread_count);
    void setWorkerQueueCapacity(std::size_t queue_capacity);

    // 过载保护：同时在执行的调用数上限（0 = 不限制，默认）。超限的新请求
    // 不入队、不占用 worker，立即返回 RESOURCE_EXHAUSTED（并计入
    // ServerStats::rejected_overloaded）。可运行时调整。
    void setMaxConcurrentCalls(std::size_t max_calls);
    [[nodiscard]] std::size_t maxConcurrentCalls() const noexcept {
        return max_concurrent_calls_.load();
    }

    // 输出背压：单个连接的待发送缓冲超过该字节数时暂停读取该连接（enable_read
    // 从 epoll 移除），待缓冲排空后自动恢复读取。必须在 start() 之前设置。
    void setConnectionHighWaterMark(std::size_t bytes);

    // 管理端口（只读最小 HTTP）：/metrics（Prometheus 文本）、/readyz
    // （健康实例 200，draining 期间 503）、/status（JSON）。必须在 start() 之前
    // 设置；port == 0 表示关闭（默认）。管理端口独立于 RPC 端口，排空期间保持
    // 可用。
    void setAdminPort(std::uint16_t port, std::string bind_address = "127.0.0.1");
    [[nodiscard]] std::uint16_t adminPort() const noexcept { return admin_port_; }

    [[nodiscard]] base::Status registerMethod(std::string service, std::string method,
                                              RpcServiceRegistry::MethodHandler handler);
    void start();

    // Close the listening socket; established connections and in-flight
    // calls continue. Forwarded to TcpServer::stopAccepting(); must be called
    // in the IO loop thread. The intended use is the first step of a
    // graceful shutdown: clients reconnect to another instance instead of
    // queuing on one that is about to exit.
    void stopAccepting();

    struct DrainReport {
        // True when every in-flight call finished and every connection closed
        // before the timeout expired.
        bool completed{false};
        std::size_t remaining_calls{0};
        std::size_t remaining_connections{0};
        std::chrono::milliseconds elapsed{0};
    };

    // Graceful protocol drain (GOAWAY):
    //   1. close the listening socket;
    //   2. send GOAWAY on every live connection (server -> client, request_id 0);
    //   3. reject REQUEST frames that arrive after GOAWAY with UNAVAILABLE
    //      ("Server is draining...") instead of dispatching them;
    //   4. let already accepted calls finish and answer them normally;
    //   5. once no call is in flight, half-close every connection (FIN after
    //      queued responses) and wait for peers to close.
    // Idempotent. Thread-safe: off the base loop it queues the start work and
    // returns without waiting. On the base loop it runs inline.
    void startDrain();

    // startDrain() plus wait until drained or timeout. Must not be called from
    // the server's base EventLoop thread (it blocks; use startDrain() there;
    // on the loop thread this returns immediately after initiating the drain
    // with completed reflecting the instant snapshot). On timeout, remaining
    // handlers are cooperatively cancelled and remaining connections are
    // force-closed; the report records the counts observed at timeout.
    [[nodiscard]] DrainReport drain(std::chrono::milliseconds timeout);

    [[nodiscard]] bool draining() const noexcept { return draining_.load(); }
    [[nodiscard]] std::size_t connectionCount() const noexcept {
        return live_connections_.load();
    }

    [[nodiscard]] std::size_t methodCount() const { return registry_.methodCount(); }
    [[nodiscard]] std::size_t activeCallCount() const;

    // ---- 服务端观测（任意线程可读） ----
    struct MethodStatSnapshot {
        std::string service;
        std::string method;
        std::uint64_t calls{0};
        std::uint64_t errors{0};
        // 从请求进入服务端到响应生成（或调用被取消/终结）的耗时直方图。
        LatencyHistogramSnapshot latency;
    };

    struct ServerStats {
        // 已分派给 handler 的调用数；total_calls == 成功 + total_errors。
        std::uint64_t total_calls{0};
        std::uint64_t total_errors{0};
        // 未分派即被拒绝的请求数（按原因拆分）。
        std::uint64_t rejected_draining{0};
        std::uint64_t rejected_overloaded{0};
        // 因输出背压暂停读取连接的累计次数。
        std::uint64_t read_pauses{0};
        std::size_t active_calls{0};
        std::size_t live_connections{0};
        bool draining{false};
        std::vector<MethodStatSnapshot> methods;
    };

    [[nodiscard]] ServerStats stats() const;
    // Prometheus text exposition（0.0.4），按 service/method 排序，输出稳定。
    [[nodiscard]] std::string metricsText() const;
    // 就绪状态：未进入排空即 ready（供 /readyz 与外部探针使用）。
    [[nodiscard]] bool ready() const noexcept { return !draining_.load(); }

  private:
    struct CallKey {
        const net::TcpConnection* connection{nullptr};
        std::uint64_t request_id{0};

        bool operator==(const CallKey&) const noexcept = default;
    };

    struct CallKeyHash {
        std::size_t operator()(const CallKey& key) const noexcept;
    };

    struct ServerLifetime {
        mutable std::shared_mutex mutex;
        bool alive{true};
    };

    struct ServerCallState {
        CallKey key;
        std::weak_ptr<net::TcpConnection> connection;
        net::EventLoop* owner_loop{nullptr};
        base::CancellationSource cancellation_source;
        net::TimerId deadline_timer;
        std::chrono::steady_clock::time_point started_at;
        std::string service;
        std::string method;
    };

    struct MethodMetrics {
        std::string service;
        std::string method;
        std::uint64_t calls{0};
        std::uint64_t errors{0};
        LatencyHistogram latency;
    };

    enum class InsertOutcome { kInserted, kDuplicate, kOverloaded };

    void onConnection(const net::TcpConnectionPtr& connection);
    void onMessage(const net::TcpConnectionPtr& connection, net::Buffer* input,
                   net::Timestamp receive_time);
    void handleFrame(const net::TcpConnectionPtr& connection, RpcFrame frame);
    void handleRequest(const net::TcpConnectionPtr& connection, RpcFrame frame);
    void handleCancel(const net::TcpConnectionPtr& connection,
                      std::uint64_t request_id);

    void startDrainInLoop();
    void sendGoAway(const net::TcpConnectionPtr& connection);
    void closeDrainedConnectionsInLoop();
    void maybeCloseDrainedConnections();
    void notifyDrainProgress();
    void installHighWaterCallback(std::size_t high_water_mark);

    // 调用终态（成功/失败/取消/连接断开/排空超时）时记录按方法指标。
    void recordCallOutcome(const ServerCallState& state, bool ok,
                           std::chrono::steady_clock::time_point observed_at);
    [[nodiscard]] std::vector<MethodStatSnapshot> snapshotMethodsLocked() const;
    [[nodiscard]] HttpResponse handleAdminRequest(const HttpRequest& request) const;
    [[nodiscard]] std::string statusJson(const ServerStats& snapshot) const;

    [[nodiscard]] InsertOutcome tryInsertActiveCall(
        const std::shared_ptr<ServerCallState>& state);
    [[nodiscard]] std::shared_ptr<ServerCallState> takeActiveCallIfSame(
        const std::shared_ptr<ServerCallState>& expected);
    [[nodiscard]] std::shared_ptr<ServerCallState> takeActiveCall(
        const net::TcpConnectionPtr& connection, std::uint64_t request_id);
    [[nodiscard]] std::vector<std::shared_ptr<ServerCallState>> takeConnectionCalls(
        const net::TcpConnectionPtr& connection);

    void finishCall(const std::shared_ptr<ServerCallState>& state,
                    base::Result<std::string> result);
    void cancelConnectionCalls(const net::TcpConnectionPtr& connection);
    void sendResponse(const net::TcpConnectionPtr& connection,
                      std::uint64_t request_id, base::Status status,
                      std::string payload, std::uint64_t server_elapsed_us);

    net::EventLoop* loop_;
    RpcCodec codec_;
    RpcServiceRegistry registry_;

    std::size_t worker_thread_count_{4};
    std::size_t worker_queue_capacity_{1024};
    std::size_t connection_high_water_mark_{8U * 1024U * 1024U};
    std::uint16_t admin_port_{0};
    std::string admin_bind_address_{"127.0.0.1"};
    std::unique_ptr<base::WorkerPool> worker_pool_;
    std::atomic_bool started_{false};
    std::atomic_bool draining_{false};
    std::atomic_size_t live_connections_{0};
    std::atomic_size_t max_concurrent_calls_{0};
    std::atomic<std::uint64_t> rejected_draining_{0};
    std::atomic<std::uint64_t> rejected_overloaded_{0};
    std::atomic<std::uint64_t> read_pauses_{0};

    // 按方法指标：只在 metrics_mutex_ 下更新（loop 线程记录 + 任意线程 snapshot）。
    mutable std::mutex metrics_mutex_;
    std::uint64_t total_calls_{0};
    std::uint64_t total_errors_{0};
    std::unordered_map<std::string, MethodMetrics> method_metrics_;

    // drain() 等待所有在途调用结束且连接关闭：状态不在本 mutex 下修改，
    // 因此用代数 + 谓词等待避免状态变化与进入阻塞之间丢失唤醒。
    mutable std::mutex drain_mutex_;
    std::condition_variable drain_condition_;
    std::uint64_t drain_generation_{0};

    mutable std::mutex active_calls_mutex_;
    std::unordered_map<CallKey, std::shared_ptr<ServerCallState>, CallKeyHash>
        active_calls_;
    std::shared_ptr<ServerLifetime> lifetime_{std::make_shared<ServerLifetime>()};

    // TcpServer 最后声明，因此最先析构；此时 active_calls_ 仍然存在，
    // 连接销毁回调仍可安全清理服务端调用状态。
    net::TcpServer tcp_server_;
    std::unique_ptr<AdminServer> admin_server_;
};

}  // namespace mmrpc::rpc
