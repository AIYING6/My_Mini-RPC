#include "mmrpc/rpc/connection_pool.h"

#include <algorithm>
#include <limits>
#include <utility>

#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/inet_address.h"

namespace mmrpc::rpc {

base::Result<std::shared_ptr<RpcConnectionPool>> RpcConnectionPool::create(
    net::EventLoop* loop, Endpoint endpoint, std::string name, CodecLimits limits) {
    if (loop == nullptr) {
        return base::Status(base::StatusCode::kInvalidArgument,
                            "RpcConnectionPool EventLoop must not be null");
    }
    const auto status = validateEndpoint(endpoint);
    if (!status.ok()) {
        return status;
    }
    return std::shared_ptr<RpcConnectionPool>(new RpcConnectionPool(
        loop, std::move(endpoint), std::move(name), limits));
}

RpcConnectionPool::RpcConnectionPool(net::EventLoop* loop, Endpoint endpoint,
                                     std::string name, CodecLimits limits)
    : loop_(loop),
      endpoint_(std::move(endpoint)),
      name_(std::move(name)),
      limits_(limits) {}

RpcConnectionPool::~RpcConnectionPool() { stop(); }

base::Status RpcConnectionPool::validateEndpoint(const Endpoint& endpoint) {
    if (endpoint.id.empty()) {
        return {base::StatusCode::kInvalidArgument, "Endpoint.id must not be empty"};
    }
    if (endpoint.host.empty() || endpoint.port == 0U) {
        return {base::StatusCode::kInvalidArgument,
                "Endpoint host and port must be valid"};
    }
    if (endpoint.min_connections == 0U || endpoint.max_connections == 0U ||
        endpoint.max_connections < endpoint.min_connections) {
        return {base::StatusCode::kInvalidArgument,
                "Connection counts must satisfy 1 <= min_connections <= max_connections"};
    }
    if (endpoint.max_inflight_per_connection == 0U ||
        endpoint.max_waiting_requests == 0U) {
        return {base::StatusCode::kInvalidArgument,
                "max_inflight_per_connection and max_waiting_requests must be positive"};
    }
    if (endpoint.connect_timeout <= std::chrono::milliseconds::zero()) {
        return {base::StatusCode::kInvalidArgument,
                "connect_timeout must be positive"};
    }
    if (endpoint.max_slot_failures == 0U) {
        return {base::StatusCode::kInvalidArgument,
                "max_slot_failures must be positive"};
    }
    return base::Status::okStatus();
}

base::Status RpcConnectionPool::start() {
    std::vector<std::shared_ptr<RpcChannel>> channels;
    {
        std::lock_guard lock(mutex_);
        if (started_ && !stopping_) {
            return base::Status::okStatus();
        }
        started_ = true;
        stopping_ = false;
        while (slots_.size() < endpoint_.min_connections) {
            (void)createSlotLocked();
        }
        channels.reserve(slots_.size());
        for (const auto& slot : slots_) {
            channels.push_back(slot->channel);
        }
    }
    for (const auto& channel : channels) {
        channel->connect();
    }
    return base::Status::okStatus();
}

void RpcConnectionPool::stop() {
    std::vector<std::shared_ptr<RpcChannel>> channels;
    {
        std::lock_guard lock(mutex_);
        if (!started_ && slots_.empty()) {
            return;
        }
        stopping_ = true;
        started_ = false;
        ++state_generation_;
        channels.reserve(slots_.size());
        for (const auto& slot : slots_) {
            channels.push_back(slot->channel);
        }
    }
    condition_.notify_all();
    for (const auto& channel : channels) {
        channel->disconnect();
    }
}

base::Status RpcConnectionPool::setRetryOptions(RpcRetryOptions options) {
    const auto status = RpcChannel::validateRetryOptions(options);
    if (!status.ok()) {
        return status;
    }
    std::vector<std::shared_ptr<RpcChannel>> channels;
    {
        std::lock_guard lock(mutex_);
        retry_options_ = options;
        channels.reserve(slots_.size());
        for (const auto& slot : slots_) {
            channels.push_back(slot->channel);
        }
    }
    for (const auto& channel : channels) {
        const auto applied = channel->setRetryOptions(options);
        if (!applied.ok()) {
            return applied;
        }
    }
    return base::Status::okStatus();
}

RpcRetryOptions RpcConnectionPool::retryOptions() const {
    std::lock_guard lock(mutex_);
    return retry_options_;
}

base::Status RpcConnectionPool::setRetryThrottling(RetryThrottleOptions options) {
    const auto status = validateRetryThrottleOptions(options);
    if (!status.ok()) {
        return status;
    }
    std::shared_ptr<RetryThrottler> throttler;
    if (options.enabled) {
        throttler = std::make_shared<RetryThrottler>(options.max_tokens, options.token_ratio);
    }
    std::vector<std::shared_ptr<RpcChannel>> channels;
    {
        std::lock_guard lock(mutex_);
        retry_throttle_options_ = options;
        retry_throttler_ = throttler;
        channels.reserve(slots_.size());
        for (const auto& slot : slots_) {
            channels.push_back(slot->channel);
        }
    }
    for (const auto& channel : channels) {
        channel->setRetryThrottler(throttler);
    }
    return base::Status::okStatus();
}

RetryThrottleOptions RpcConnectionPool::retryThrottlingOptions() const {
    std::lock_guard lock(mutex_);
    return retry_throttle_options_;
}

bool RpcConnectionPool::waitUntilReady(std::chrono::milliseconds timeout) {
    if (timeout <= std::chrono::milliseconds::zero()) {
        return false;
    }
    std::unique_lock lock(mutex_);
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (true) {
        if (stopping_ || !started_) {
            return false;
        }
        const auto connected = std::count_if(
            slots_.begin(), slots_.end(),
            [](const std::shared_ptr<Slot>& slot) { return slot->channel->connected(); });
        if (static_cast<std::size_t>(connected) >= endpoint_.min_connections) {
            return true;
        }
        const std::uint64_t observed_generation = state_generation_;
        if (!condition_.wait_until(lock, deadline, [this, observed_generation] {
                return state_generation_ != observed_generation || stopping_ || !started_;
            })) {
            return false;
        }
    }
}

base::Result<RpcResponse> RpcConnectionPool::call(
    std::string service, std::string method, std::string payload,
    std::chrono::milliseconds timeout, RpcCallOptions options) {
    if (loop_->isInLoopThread()) {
        return base::Status(base::StatusCode::kInvalidArgument,
                            "Synchronous RpcConnectionPool::call cannot run on the EventLoop thread");
    }
    if (timeout <= std::chrono::milliseconds::zero()) {
        return base::Status(base::StatusCode::kInvalidArgument,
                            "Connection-pool call timeout must be positive");
    }
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    const auto call_started = std::chrono::steady_clock::now();
    auto result = executeCall(std::move(service), std::move(method),
                              std::move(payload), deadline, std::move(options));
    const auto call_elapsed = std::chrono::steady_clock::now() - call_started;
    {
        std::lock_guard lock(mutex_);
        ++total_calls_;
        if (result.ok()) {
            ++successful_calls_;
        } else {
            ++failed_calls_;
        }
        latency_.observe(
            std::chrono::duration_cast<std::chrono::nanoseconds>(call_elapsed));
    }
    return result;
}

base::Result<RpcResponse> RpcConnectionPool::executeCall(
    std::string service, std::string method, std::string payload,
    std::chrono::steady_clock::time_point deadline, RpcCallOptions options) {
    auto acquired = acquire(deadline);
    if (!acquired.ok()) {
        return acquired.status();
    }
    const auto slot = std::move(acquired).value();

    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
        release(slot, true, std::chrono::nanoseconds::zero());
        return base::Status(base::StatusCode::kDeadlineExceeded,
                            "Request deadline expired while waiting in connection pool");
    }
    auto remaining =
        std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
    if (remaining <= std::chrono::milliseconds::zero()) {
        remaining = std::chrono::milliseconds(1);
    }

    const auto channel_started = std::chrono::steady_clock::now();
    auto result = slot->channel->call(std::move(service), std::move(method),
                                      std::move(payload), remaining,
                                      std::move(options));
    const auto channel_elapsed = std::chrono::steady_clock::now() - channel_started;
    release(slot, result.ok(),
            std::chrono::duration_cast<std::chrono::nanoseconds>(channel_elapsed));
    return result;
}

ConnectionPoolStats RpcConnectionPool::stats() const {
    std::lock_guard lock(mutex_);
    ConnectionPoolStats result;
    result.connection_count = slots_.size();
    result.waiting_requests = waiting_requests_;
    result.total_calls = total_calls_;
    result.successful_calls = successful_calls_;
    result.failed_calls = failed_calls_;
    result.evicted_slots = evicted_slots_;
    result.latency = latency_.snapshot();
    result.retry_attempts = retired_retry_attempts_;
    result.retry_successes = retired_retry_successes_;
    result.retry_throttled = retired_retry_throttled_;
    result.slots.reserve(slots_.size());
    for (const auto& slot : slots_) {
        const bool connected = slot->channel->connected();
        result.connected_count += connected ? 1U : 0U;
        result.total_in_flight += slot->in_flight;
        const auto attempts = slot->channel->retryAttemptCount();
        const auto successes = slot->channel->retrySuccessCount();
        const auto throttled = slot->channel->retryThrottledCount();
        result.retry_attempts += attempts;
        result.retry_successes += successes;
        result.retry_throttled += throttled;
        result.slots.push_back({slot->index, connected, slot->in_flight,
                                slot->transport_failures, slot->consecutive_failures,
                                slot->latency.snapshot(), attempts, successes, throttled});
    }
    return result;
}

std::shared_ptr<RpcConnectionPool::Slot> RpcConnectionPool::createSlotLocked() {
    auto slot = std::make_shared<Slot>();
    slot->index = slots_.size();
    slot->channel = RpcChannel::create(
        loop_, net::InetAddress(endpoint_.host, endpoint_.port),
        name_ + "-" + endpoint_.id + "-" + std::to_string(slot->index), limits_);
    const std::weak_ptr<RpcConnectionPool> weak_self = weak_from_this();
    slot->channel->setReconnectBackoff(endpoint_.retry_initial_delay,
                                       endpoint_.retry_maximum_delay);
    (void)slot->channel->setRetryOptions(retry_options_);
    slot->channel->setRetryThrottler(retry_throttler_);
    slot->channel->setConnectionStateCallback([weak_self](bool connected) {
        (void)connected;
        if (auto self = weak_self.lock()) {
            self->onConnectionStateChanged();
        }
    });
    slots_.push_back(slot);
    return slot;
}

std::shared_ptr<RpcChannel> RpcConnectionPool::evictSlotLocked(
    const std::shared_ptr<Slot>& slot) {
    auto iterator = std::find(slots_.begin(), slots_.end(), slot);
    if (iterator == slots_.end()) {
        return {};
    }
    auto channel = (*iterator)->channel;
    retired_retry_attempts_ += channel->retryAttemptCount();
    retired_retry_successes_ += channel->retrySuccessCount();
    retired_retry_throttled_ += channel->retryThrottledCount();
    slots_.erase(iterator);
    for (std::size_t i = 0; i < slots_.size(); ++i) {
        slots_[i]->index = i;
    }
    return channel;
}

std::shared_ptr<RpcConnectionPool::Slot>
RpcConnectionPool::selectLeastInflightLocked() const {
    std::shared_ptr<Slot> selected;
    for (const auto& slot : slots_) {
        if (!slot->channel->connected() || slot->channel->draining() ||
            slot->in_flight >= endpoint_.max_inflight_per_connection) {
            continue;
        }
        if (!selected || slot->in_flight < selected->in_flight ||
            (slot->in_flight == selected->in_flight && slot->index < selected->index)) {
            selected = slot;
        }
    }
    return selected;
}

base::Result<std::shared_ptr<RpcConnectionPool::Slot>> RpcConnectionPool::acquire(
    std::chrono::steady_clock::time_point deadline) {
    std::unique_lock lock(mutex_);
    if (!started_ || stopping_) {
        return base::Status(base::StatusCode::kUnavailable,
                            "Connection pool is not started or is stopping");
    }

    bool registered_waiter = false;
    auto unregister_waiter = [this, &registered_waiter] {
        if (registered_waiter) {
            --waiting_requests_;
            registered_waiter = false;
        }
    };

    while (true) {
        if (!started_ || stopping_) {
            unregister_waiter();
            return base::Status(base::StatusCode::kUnavailable,
                                "Connection pool stopped while request was waiting");
        }

        const std::uint64_t observed_generation = state_generation_;
        if (auto selected = selectLeastInflightLocked()) {
            ++selected->in_flight;
            unregister_waiter();
            return selected;
        }

        if (slots_.size() < endpoint_.max_connections) {
            auto channel = createSlotLocked()->channel;
            channel->connect();
        }

        if (!registered_waiter) {
            if (waiting_requests_ >= endpoint_.max_waiting_requests) {
                return base::Status(base::StatusCode::kResourceExhausted,
                                    "Connection pool bounded wait queue is full");
            }
            ++waiting_requests_;
            registered_waiter = true;
        }

        // 带谓词等待：任何连接状态变化、槽位释放或 stop 都会在 mutex_ 下推进代数并唤醒，
        // 即使通知发生在"检查无可用槽位"到"真正阻塞"之间也不会丢失。
        if (!condition_.wait_until(lock, deadline, [this, observed_generation] {
                return state_generation_ != observed_generation || !started_ || stopping_;
            })) {
            unregister_waiter();
            return base::Status(base::StatusCode::kDeadlineExceeded,
                                "Timed out waiting for an available RPC connection");
        }
    }
}

void RpcConnectionPool::release(const std::shared_ptr<Slot>& slot, bool call_succeeded,
                                std::chrono::nanoseconds channel_elapsed) {
    std::shared_ptr<RpcChannel> channel_to_disconnect;
    std::shared_ptr<RpcChannel> channel_to_connect;
    {
        std::lock_guard lock(mutex_);
        if (slot->in_flight > 0U) {
            --slot->in_flight;
        }
        if (channel_elapsed > std::chrono::nanoseconds::zero()) {
            slot->latency.observe(channel_elapsed);
        }
        bool evicted = false;
        if (!call_succeeded && !slot->channel->connected()) {
            ++slot->transport_failures;
            ++slot->consecutive_failures;
            if (slot->in_flight == 0U &&
                slot->consecutive_failures >= endpoint_.max_slot_failures) {
                channel_to_disconnect = evictSlotLocked(slot);
                if (channel_to_disconnect) {
                    ++evicted_slots_;
                    evicted = true;
                }
            }
        } else {
            // 调用成功或通道仍连通（含服务端业务错误）：链路是健康的，清零连续失败。
            slot->consecutive_failures = 0;
        }
        if (evicted && started_ && !stopping_) {
            channel_to_connect = createSlotLocked()->channel;
        }
        ++state_generation_;
    }
    if (channel_to_disconnect) {
        channel_to_disconnect->disconnect();
    }
    if (channel_to_connect) {
        channel_to_connect->connect();
    }
    condition_.notify_one();
}

void RpcConnectionPool::onConnectionStateChanged() {
    {
        std::lock_guard lock(mutex_);
        ++state_generation_;
    }
    condition_.notify_all();
}

}  // namespace mmrpc::rpc
