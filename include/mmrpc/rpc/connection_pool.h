#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/base/result.h"
#include "mmrpc/base/status.h"
#include "mmrpc/rpc/endpoint.h"
#include "mmrpc/rpc/latency_histogram.h"
#include "mmrpc/rpc/rpc_channel.h"

namespace mmrpc::net {
class EventLoop;
}

namespace mmrpc::rpc {

struct ConnectionPoolSlotStats {
    std::size_t index{0};
    bool connected{false};
    std::size_t in_flight{0};
    // 该槽位历史上观察到的传输层失败次数与当前连续失败次数。
    std::size_t transport_failures{0};
    std::size_t consecutive_failures{0};
    // 该槽位通道级 call 耗时直方图（不含连接池排队等待）。
    LatencyHistogramSnapshot latency;
    // 该槽位通道上的重试计数（见 RpcChannel::retryAttemptCount 等）。
    std::size_t retry_attempts{0};
    std::size_t retry_successes{0};
    std::size_t retry_throttled{0};
};

struct ConnectionPoolStats {
    std::size_t connection_count{0};
    std::size_t connected_count{0};
    std::size_t total_in_flight{0};
    std::size_t waiting_requests{0};
    // 通过参数校验的 call() 计数；total_calls == successful_calls + failed_calls。
    std::size_t total_calls{0};
    std::size_t successful_calls{0};
    std::size_t failed_calls{0};
    // 因连续传输失败被剔除并替换掉的槽位总数。
    std::size_t evicted_slots{0};
    // 端到端 call() 耗时直方图（含连接池排队等待、自动重试和通道调用）。
    LatencyHistogramSnapshot latency;
    // 池级重试计数：现存槽位 + 已剔除槽位累计（剔除不会丢失历史计数）。
    std::size_t retry_attempts{0};
    std::size_t retry_successes{0};
    std::size_t retry_throttled{0};
    std::vector<ConnectionPoolSlotStats> slots;
};

/**
 * @brief 为一个 Endpoint 管理多条 RpcChannel，使用 Least-In-Flight 选连接，并通过有界等待
 *   队列保护内存和尾延迟。
 *
 * 健康管理：
 *   一次调用返回失败且对应通道已不处于 connected 状态时，记为一次传输层失败；
 *   同一槽位连续达到 Endpoint::max_slot_failures 次且无在途调用时，该槽位会被
 *   剔除（断开旧通道）并补建一条新通道。正常返回（含服务端业务错误）会清零
 *   连续失败计数。idempotent 调用的自动重试由 RpcChannel 自身完成，连接池不重复发送。
 *
 * 线程模型：
 *   RpcChannel 的网络状态仍归 EventLoop；连接池计数和等待条件由独立 mutex 保护。
 */
class RpcConnectionPool final : private base::NonCopyable,
                                public std::enable_shared_from_this<RpcConnectionPool> {
  public:
    static base::Result<std::shared_ptr<RpcConnectionPool>> create(
        net::EventLoop* loop, Endpoint endpoint,
        std::string name = "RpcConnectionPool", CodecLimits limits = {});
    ~RpcConnectionPool();

    [[nodiscard]] base::Status start();
    void stop();

    // 对池内所有槽位的 RpcChannel 生效（现有槽位立即更新，后续新建槽位继承）。
    // 用于统一配置 idempotent 调用的自动重试策略；校验规则同 RpcChannel。
    [[nodiscard]] base::Status setRetryOptions(RpcRetryOptions options);
    [[nodiscard]] RpcRetryOptions retryOptions() const;

    // 给池内所有槽位启用/关闭重试令牌桶。开启时所有槽位（含后续新建和剔除后
    // 替换的槽位）共享同一个令牌桶，语义上等价于 gRPC 的 per-server retry
    // throttling；校验规则见 validateRetryThrottleOptions()。
    [[nodiscard]] base::Status setRetryThrottling(RetryThrottleOptions options);
    [[nodiscard]] RetryThrottleOptions retryThrottlingOptions() const;

    [[nodiscard]] bool waitUntilReady(std::chrono::milliseconds timeout);
    [[nodiscard]] bool waitUntilReady() { return waitUntilReady(endpoint_.connect_timeout); }

    [[nodiscard]] base::Result<RpcResponse> call(
        std::string service, std::string method, std::string payload,
        std::chrono::milliseconds timeout, RpcCallOptions options = {});

    [[nodiscard]] ConnectionPoolStats stats() const;
    [[nodiscard]] const Endpoint& endpoint() const noexcept { return endpoint_; }

  private:
    struct Slot {
        std::size_t index{0};
        std::shared_ptr<RpcChannel> channel;
        std::size_t in_flight{0};
        std::size_t transport_failures{0};
        std::size_t consecutive_failures{0};
        LatencyHistogram latency;
    };

    RpcConnectionPool(net::EventLoop* loop, Endpoint endpoint, std::string name,
                      CodecLimits limits);

    [[nodiscard]] static base::Status validateEndpoint(const Endpoint& endpoint);
    [[nodiscard]] base::Result<RpcResponse> executeCall(
        std::string service, std::string method, std::string payload,
        std::chrono::steady_clock::time_point deadline, RpcCallOptions options);
    std::shared_ptr<Slot> createSlotLocked();
    // 从 slots_ 移除指定槽位、重排剩余槽位下标并返回旧通道；调用方在锁外断开。
    std::shared_ptr<RpcChannel> evictSlotLocked(const std::shared_ptr<Slot>& slot);
    [[nodiscard]] std::shared_ptr<Slot> selectLeastInflightLocked() const;
    [[nodiscard]] base::Result<std::shared_ptr<Slot>> acquire(
        std::chrono::steady_clock::time_point deadline);
    void release(const std::shared_ptr<Slot>& slot, bool call_succeeded,
                 std::chrono::nanoseconds channel_elapsed);
    void onConnectionStateChanged();

    net::EventLoop* loop_;
    Endpoint endpoint_;
    std::string name_;
    CodecLimits limits_;

    mutable std::mutex mutex_;
    std::condition_variable condition_;
    std::vector<std::shared_ptr<Slot>> slots_;
    std::size_t waiting_requests_{0};
    std::size_t total_calls_{0};
    std::size_t successful_calls_{0};
    std::size_t failed_calls_{0};
    std::size_t evicted_slots_{0};
    LatencyHistogram latency_;
    RpcRetryOptions retry_options_;
    RetryThrottleOptions retry_throttle_options_;
    std::shared_ptr<RetryThrottler> retry_throttler_;
    // 已剔除槽位在剔除时快照下来的重试计数，使 stats() 不会随槽位替换丢失历史。
    std::size_t retired_retry_attempts_{0};
    std::size_t retired_retry_successes_{0};
    std::size_t retired_retry_throttled_{0};
    // 每次连接状态或槽位可用性变化都在 mutex_ 下自增；等待方记录进入等待前的代数并用
    // condition_variable 的带谓词等待，确保状态变化与进入阻塞之间不会丢失唤醒。
    // （连接的连通状态由 RpcChannel 自身的锁维护，EventLoop 线程回调时不会持有 mutex_。）
    std::uint64_t state_generation_{0};
    bool started_{false};
    bool stopping_{false};
};

}  // namespace mmrpc::rpc
