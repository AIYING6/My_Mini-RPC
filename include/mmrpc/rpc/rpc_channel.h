#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/base/result.h"
#include "mmrpc/base/status.h"
#include "mmrpc/coroutine/task.h"
#include "mmrpc/net/callbacks.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/net/timer.h"
#include "mmrpc/rpc/pending_call.h"
#include "mmrpc/rpc/retry_throttler.h"
#include "mmrpc/rpc/rpc_codec.h"

namespace mmrpc::net {
class EventLoop;
class TcpClient;
}

namespace mmrpc::rpc {

class RpcChannel;

/**
 * @brief 单次 RPC 调用的可选请求元数据。
 *
 * 语义：
 *   - 三个字段都会编码进 REQUEST 帧 metadata，并在服务端作为
 *     RpcRequestContext::metadata 原样交给 handler；
 *   - idempotent 决定客户端是否允许自动重试（重试预算见 RpcRetryOptions）：
 *     为 true 时，仅当尝试遇到**传输层失败**（发送时没有可用连接、连接在收到
 *     RESPONSE 前关闭）才会在剩余 deadline 内按指数退避重发同一请求；服务端
 *     返回的业务错误（哪怕状态码是 kUnavailable）、deadline 超时、显式取消和
 *     协议错误都不会重试。为 false 时第一次失败即终结。
 */
struct RpcCallOptions {
    std::string trace_id;
    bool idempotent{false};
    std::string caller{"mmrpc-client"};
};

/**
 * @brief 客户端自动重试策略（仅对 RpcCallOptions::idempotent == true 的调用生效）。
 *
 * max_attempts 包含首次尝试；每次重试前按 initial_delay * multiplier^(n-2)
 * 指数退避并封顶 maximum_delay，再叠加 ±jitter_ratio 的对称随机抖动
 * （默认 ±20%，见 mmrpc/base/jitter.h），避免多个客户端在共享故障恢复后
 * 同一时刻重试。重试总时长受调用自身 deadline 约束：如果下一次退避后
 * 已经超过 deadline，则直接返回最后一次传输失败。
 */
struct RpcRetryOptions {
    std::size_t max_attempts{3};
    std::chrono::milliseconds initial_delay{100};
    std::chrono::milliseconds maximum_delay{1000};
    double multiplier{2.0};
    // 退避抖动比例，取值 [0, 1]；0 表示确定性退避。
    double jitter_ratio{0.2};
};

/**
 * @brief 客户端心跳参数。
 *
 * 作用：检测半开连接（对端掉电、NAT 表项超时、中间防火墙静默丢弃）。
 * 仅依赖 SO_KEEPALIVE 时，Linux 默认要 2 小时才开始探测，期间所有在途请求
 * 都会卡到 deadline 才失败。心跳把这个窗口压到 idle_interval + pong_timeout。
 *
 * 语义：
 *   - 连接空闲（未收到任何帧）超过 idle_interval 时发送 PING；
 *   - PING 发出后 pong_timeout 内未收到 PONG，判定连接失效，forceClose 触发重连；
 *   - 任何帧到达都会刷新空闲计时，所以高负载连接不会发无谓的 PING。
 *
 * 默认关闭（enabled = false）；需要时在 connect() 之前调用 setHeartbeatOptions()。
 */
struct HeartbeatOptions {
    bool enabled{false};
    std::chrono::milliseconds idle_interval{std::chrono::milliseconds(15000)};
    std::chrono::milliseconds pong_timeout{std::chrono::milliseconds(5000)};
};

/**
 * @brief 一次异步 RPC 的轻量取消句柄。
 *
 * cancel() 只请求取消。真正的状态转换、CANCEL 帧发送和回调触发会统一回到
 * RpcChannel 所属 EventLoop 中执行。
 */
class RpcCallHandle {
  public:
    RpcCallHandle() = default;

    void cancel() const;
    [[nodiscard]] bool valid() const noexcept { return request_id_ != 0U; }
    [[nodiscard]] std::uint64_t requestId() const noexcept { return request_id_; }

  private:
    RpcCallHandle(std::weak_ptr<RpcChannel> channel, std::uint64_t request_id)
        : channel_(std::move(channel)), request_id_(request_id) {}

    std::weak_ptr<RpcChannel> channel_;
    std::uint64_t request_id_{0};
    friend class RpcChannel;
};

/**
 * @brief 在客户端建立 TCP 连接，提供同步、回调异步和 C++20 协程三种 RPC 调用方式。
 *
 * 完成模型：
 *   RESPONSE、Deadline、主动取消、断连都先从 PendingCallTable 中取得唯一调用，
 *   然后由 PendingCall::tryComplete() 进入一次终态。
 */
class RpcChannel final : private base::NonCopyable,
                         public std::enable_shared_from_this<RpcChannel> {
  public:
    static std::shared_ptr<RpcChannel> create(net::EventLoop* loop,
                                              const net::InetAddress& server_address,
                                              std::string name = "RpcChannel",
                                              CodecLimits limits = {});
    ~RpcChannel();

    void connect();
    void disconnect();
    [[nodiscard]] bool waitUntilConnected(std::chrono::milliseconds timeout);
    [[nodiscard]] bool waitUntilDisconnected(std::chrono::milliseconds timeout);

    [[nodiscard]] base::Result<RpcResponse> call(
        std::string service, std::string method, std::string payload,
        std::chrono::milliseconds timeout, RpcCallOptions options = {});

    [[nodiscard]] RpcCallHandle callAsync(
        std::string service, std::string method, std::string payload,
        std::chrono::milliseconds timeout, RpcCallback callback,
        RpcCallOptions options = {});

    [[nodiscard]] coroutine::Task<base::Result<RpcResponse>> coCall(
        std::string service, std::string method, std::string payload,
        std::chrono::milliseconds timeout, RpcCallOptions options = {});

    using ConnectionStateCallback = std::function<void(bool connected)>;

    void cancel(std::uint64_t request_id);
    void setConnectionStateCallback(ConnectionStateCallback callback);
    void setReconnectBackoff(std::chrono::milliseconds initial_delay,
                             std::chrono::milliseconds maximum_delay,
                             double multiplier = 2.0);

    /**
     * @brief 配置 idempotent 调用的自动重试策略。
     *
     * 要求 max_attempts >= 1、initial_delay > 0、
     * maximum_delay >= initial_delay、multiplier >= 1.0。
     * 可在任意时刻调用；对之后完成的失败尝试生效。
     */
    [[nodiscard]] static base::Status validateRetryOptions(const RpcRetryOptions& options);
    [[nodiscard]] base::Status setRetryOptions(RpcRetryOptions options);

    /**
     * @brief 配置重试令牌桶，防止故障期间集中重试形成重试风暴。
     *
     * enabled == false 会清除现有令牌桶，之后重试只受 max_attempts 约束。校验规则见
     * validateRetryThrottleOptions()。setRetryThrottler() 主要用于连接池让
     * 同一 Endpoint 的多个槽位共享一个令牌桶。
     */
    [[nodiscard]] base::Status setRetryThrottling(RetryThrottleOptions options);
    void setRetryThrottler(std::shared_ptr<RetryThrottler> throttler);

    /**
     * @brief 配置心跳。必须在 connect() 之前调用；已连接后再修改会返回错误。
     *
     * 要求 idle_interval > 0、pong_timeout > 0，且 idle_interval >= 50ms
     * 避免定时器空转。
     */
    [[nodiscard]] base::Status setHeartbeatOptions(HeartbeatOptions options);

    [[nodiscard]] bool connected() const;
    // True after the peer sent GOAWAY on the current connection and before
    // that connection is replaced/closed. No new call is sent while draining;
    // in-flight calls are still answered by the peer's drain logic.
    [[nodiscard]] bool draining() const;
    [[nodiscard]] std::size_t pendingCallCount() const { return pending_calls_.size(); }
    // 重试可观测计数（任意线程可读，单调递增）：
    //   retryAttemptCount()    已调度的重试次数（不含首次尝试）；
    //   retrySuccessCount()    经过至少一次重试后成功的逻辑调用数；
    //   retryThrottledCount()  因令牌桶低于阈值而被拒绝重试的次数。
    [[nodiscard]] std::size_t retryAttemptCount() const noexcept {
        return retry_attempt_count_.load();
    }
    [[nodiscard]] std::size_t retrySuccessCount() const noexcept {
        return retry_success_count_.load();
    }
    [[nodiscard]] std::size_t retryThrottledCount() const noexcept {
        return retry_throttled_count_.load();
    }
    [[nodiscard]] std::size_t heartbeatPingCount() const noexcept {
        return heartbeat_ping_count_.load();
    }
    [[nodiscard]] bool heartbeatAwaitingPong() const noexcept {
        return heartbeat_awaiting_pong_.load();
    }

  private:
    struct StartedCall {
        RpcCallHandle handle;
        std::shared_ptr<PendingCall> pending;
    };

    // 一次逻辑调用的重试上下文；只在 EventLoop 线程读写。
    struct RetryContext {
        std::string service;
        std::string method;
        std::string payload;
        std::chrono::steady_clock::time_point deadline{};
        RpcCallOptions options;
        std::size_t attempt{1};
        // True while a retry timer is armed for this call. The call stays in
        // pending_calls_ during backoff so cancel()/deadline still work, which
        // means a later connection close also reaches handleTransportFailure();
        // this flag keeps that path from arming a second timer that would send
        // the same request_id twice on one connection.
        bool retry_scheduled{false};
    };

    RpcChannel(net::EventLoop* loop, net::InetAddress server_address, std::string name,
               CodecLimits limits);
    void initializeClientCallbacks();
    [[nodiscard]] StartedCall beginCall(std::string service, std::string method,
                                        std::string payload,
                                        std::chrono::steady_clock::time_point deadline,
                                        RpcCallback callback, RpcCallOptions options);
    void startCallInLoop(std::uint64_t request_id,
                         const std::shared_ptr<PendingCall>& pending,
                         std::string service, std::string method, std::string payload,
                         std::chrono::steady_clock::time_point deadline,
                         RpcCallOptions options);
    void sendAttemptInLoop(std::uint64_t request_id,
                           const std::shared_ptr<PendingCall>& pending);
    void retryAttemptInLoop(std::uint64_t request_id,
                            const std::shared_ptr<PendingCall>& pending);
    // pending 已从 pending_calls_ 取出；决定重试（重新入表并调度）或终结。
    void handleTransportFailure(const std::shared_ptr<PendingCall>& pending,
                                const base::Status& status);
    [[nodiscard]] RpcRetryOptions currentRetryOptions() const;
    [[nodiscard]] std::shared_ptr<RetryThrottler> currentRetryThrottler() const;
    [[nodiscard]] bool isStopped() const;
    void onClientDeadline(std::uint64_t request_id,
                          const std::shared_ptr<PendingCall>& expected);
    void cancelInLoop(std::uint64_t request_id, base::Status status);
    void completePending(const std::shared_ptr<PendingCall>& pending,
                         base::Result<RpcResponse> result);
    void sendCancelFrame(std::uint64_t request_id);
    void failAllPending(const base::Status& status, bool retryable_transport_failure);
    void dispatchStandaloneResult(RpcCallback callback,
                                  base::Result<RpcResponse> result);

    void onConnection(const net::TcpConnectionPtr& connection);
    void onMessage(const net::TcpConnectionPtr& connection, net::Buffer* input,
                   net::Timestamp receive_time);
    void handleFrame(RpcFrame frame);

    void startHeartbeatInLoop();
    void stopHeartbeatInLoop();
    void onHeartbeatTick();
    void noteFrameReceivedInLoop();

    net::EventLoop* loop_;
    net::InetAddress server_address_;
    std::string name_;
    std::shared_ptr<net::TcpClient> client_;
    RpcCodec codec_;
    PendingCallTable pending_calls_;
    std::atomic_uint64_t next_request_id_{1};

    mutable std::mutex connection_mutex_;
    std::condition_variable connection_condition_;
    net::TcpConnectionPtr connection_;
    bool stopped_{false};
    bool draining_{false};
    ConnectionStateCallback connection_state_callback_;
    RpcRetryOptions retry_options_;
    std::shared_ptr<RetryThrottler> retry_throttler_;

    // 逻辑调用（含正在退避等待重试的调用）的上下文，只在 EventLoop 线程读写。
    // 与 pending_calls_ 不同：重试等待期间 pending_calls_ 仍保留该调用，
    // 但 end-to-end deadline 计时器只从首次尝试开始计一次。
    std::unordered_map<std::uint64_t, RetryContext> retry_contexts_;

    // 心跳状态。只在 EventLoop 线程中读写（start/stop/tick/receive 全部在 loop 内）。
    HeartbeatOptions heartbeat_options_;
    net::TimerId heartbeat_timer_;
    std::chrono::steady_clock::time_point last_receive_time_{};
    bool heartbeat_started_{false};
    std::chrono::steady_clock::time_point awaiting_pong_since_{};

    // 对外可观测计数器，允许任意线程读取。
    std::atomic_size_t heartbeat_ping_count_{0};
    std::atomic_bool heartbeat_awaiting_pong_{false};
    std::atomic_size_t retry_attempt_count_{0};
    std::atomic_size_t retry_success_count_{0};
    std::atomic_size_t retry_throttled_count_{0};
};

}  // namespace mmrpc::rpc
