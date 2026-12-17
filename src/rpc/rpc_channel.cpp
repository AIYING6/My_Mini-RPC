#include "mmrpc/rpc/rpc_channel.h"

#include <algorithm>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <limits>
#include <optional>
#include <utility>

#include "mmrpc/base/jitter.h"
#include "mmrpc/net/buffer.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/tcp_client.h"
#include "mmrpc/net/tcp_connection.h"
#include "mmrpc/rpc/metadata_codec.h"

namespace mmrpc::rpc {

namespace {

constexpr std::chrono::milliseconds kMinimumRetryDelay{1};

// 第 attempt 次尝试（attempt >= 2）之前应等待的退避时长。
std::chrono::milliseconds retryDelayBeforeAttempt(std::size_t attempt,
                                                  const RpcRetryOptions& options) {
    std::chrono::milliseconds delay = options.initial_delay;
    for (std::size_t current = 2; current < attempt; ++current) {
        const double next = static_cast<double>(delay.count()) * options.multiplier;
        if (next >= static_cast<double>(options.maximum_delay.count())) {
            return std::max(options.maximum_delay, kMinimumRetryDelay);
        }
        delay = std::chrono::milliseconds(static_cast<std::int64_t>(next));
    }
    return std::max(std::min(delay, options.maximum_delay), kMinimumRetryDelay);
}

class RpcCallAwaitable {
  public:
    RpcCallAwaitable(std::shared_ptr<RpcChannel> channel, std::string service,
                     std::string method, std::string payload,
                     std::chrono::milliseconds timeout, RpcCallOptions options)
        : channel_(std::move(channel)),
          service_(std::move(service)),
          method_(std::move(method)),
          payload_(std::move(payload)),
          timeout_(timeout),
          options_(std::move(options)),
          state_(std::make_shared<State>()) {}

    RpcCallAwaitable(const RpcCallAwaitable&) = delete;
    RpcCallAwaitable& operator=(const RpcCallAwaitable&) = delete;
    RpcCallAwaitable(RpcCallAwaitable&&) = default;
    RpcCallAwaitable& operator=(RpcCallAwaitable&&) = default;

    ~RpcCallAwaitable() {
        if (!state_) {
            return;
        }
        RpcCallHandle handle;
        {
            std::lock_guard lock(state_->mutex);
            if (state_->ready) {
                return;
            }
            state_->abandoned = true;
            handle = state_->handle;
        }
        handle.cancel();
    }

    [[nodiscard]] bool await_ready() const noexcept { return false; }

    bool await_suspend(std::coroutine_handle<> continuation) {
        {
            std::lock_guard lock(state_->mutex);
            state_->continuation = continuation;
            state_->suspend_decision_pending = true;
        }

        const auto state = state_;
        auto handle = channel_->callAsync(
            std::move(service_), std::move(method_), std::move(payload_), timeout_,
            [state](base::Result<RpcResponse> result) mutable {
                std::coroutine_handle<> continuation_to_resume;
                {
                    std::lock_guard lock(state->mutex);
                    state->result.emplace(std::move(result));
                    state->ready = true;
                    if (!state->suspend_decision_pending && state->suspended &&
                        !state->abandoned) {
                        continuation_to_resume = state->continuation;
                    }
                }
                if (continuation_to_resume) {
                    continuation_to_resume.resume();
                }
            },
            std::move(options_));

        {
            std::lock_guard lock(state_->mutex);
            state_->handle = handle;
            state_->suspend_decision_pending = false;
            if (state_->ready) {
                return false;
            }
            state_->suspended = true;
        }
        return true;
    }

    base::Result<RpcResponse> await_resume() {
        std::lock_guard lock(state_->mutex);
        if (!state_->result.has_value()) {
            return base::Status(base::StatusCode::kInternal,
                                "RPC coroutine resumed without a completed result");
        }
        return std::move(*state_->result);
    }

  private:
    struct State {
        std::mutex mutex;
        std::optional<base::Result<RpcResponse>> result;
        std::coroutine_handle<> continuation{};
        RpcCallHandle handle;
        bool ready{false};
        bool abandoned{false};
        bool suspend_decision_pending{false};
        bool suspended{false};
    };

    std::shared_ptr<RpcChannel> channel_;
    std::string service_;
    std::string method_;
    std::string payload_;
    std::chrono::milliseconds timeout_;
    RpcCallOptions options_;
    std::shared_ptr<State> state_;
};
}  // namespace

void RpcCallHandle::cancel() const {
    if (request_id_ == 0U) {
        return;
    }
    if (auto channel = channel_.lock()) {
        channel->cancel(request_id_);
    }
}

std::shared_ptr<RpcChannel> RpcChannel::create(net::EventLoop* loop,
                                               const net::InetAddress& server_address,
                                               std::string name, CodecLimits limits) {
    auto channel = std::shared_ptr<RpcChannel>(
        new RpcChannel(loop, server_address, std::move(name), limits));
    channel->initializeClientCallbacks();
    return channel;
}

RpcChannel::RpcChannel(net::EventLoop* loop, net::InetAddress server_address,
                       std::string name, CodecLimits limits)
    : loop_(loop),
      server_address_(std::move(server_address)),
      name_(std::move(name)),
      client_(net::TcpClient::create(loop_, server_address_, name_)),
      codec_(limits) {}

RpcChannel::~RpcChannel() {
    disconnect();
    if (client_) {
        client_->stop();
    }
    // 析构发生在任意线程；此时不可能有持有 shared_ptr 的 loop 回调正在执行，
    // 因此可以直接丢弃 loop 线程私有表（仍等待的计时器回调只会看到 weak_ptr 失效）。
    retry_contexts_.clear();
    failAllPending(
        {base::StatusCode::kUnavailable, "RpcChannel was destroyed; pending requests were terminated"},
        false);
}

void RpcChannel::initializeClientCallbacks() {
    const std::weak_ptr<RpcChannel> weak_self = shared_from_this();
    client_->setConnectionCallback([weak_self](const net::TcpConnectionPtr& connection) {
        if (auto self = weak_self.lock()) {
            self->onConnection(connection);
        }
    });
    client_->setMessageCallback(
        [weak_self](const net::TcpConnectionPtr& connection, net::Buffer* input,
                    net::Timestamp receive_time) {
            if (auto self = weak_self.lock()) {
                self->onMessage(connection, input, receive_time);
            } else {
                input->retrieveAll();
            }
        });
}

void RpcChannel::connect() {
    {
        std::lock_guard lock(connection_mutex_);
        stopped_ = false;
        draining_ = false;
    }
    client_->connect();
}

void RpcChannel::disconnect() {
    {
        std::lock_guard lock(connection_mutex_);
        stopped_ = true;
        draining_ = false;
    }
    if (client_) {
        client_->disconnect();
    }
}

bool RpcChannel::waitUntilConnected(std::chrono::milliseconds timeout) {
    std::unique_lock lock(connection_mutex_);
    return connection_condition_.wait_for(lock, timeout, [this] {
        return connection_ && connection_->connected();
    });
}

bool RpcChannel::waitUntilDisconnected(std::chrono::milliseconds timeout) {
    std::unique_lock lock(connection_mutex_);
    return connection_condition_.wait_for(lock, timeout, [this] { return !connection_; });
}

base::Result<RpcResponse> RpcChannel::call(std::string service, std::string method,
                                           std::string payload,
                                           std::chrono::milliseconds timeout,
                                           RpcCallOptions options) {
    if (loop_->isInLoopThread()) {
        return base::Status(base::StatusCode::kInvalidArgument,
                            "Synchronous RpcChannel::call cannot run on the EventLoop thread");
    }
    if (timeout <= std::chrono::milliseconds::zero()) {
        return base::Status(base::StatusCode::kInvalidArgument, "timeout must be positive");
    }

    const auto deadline = std::chrono::steady_clock::now() + timeout;
    {
        std::unique_lock lock(connection_mutex_);
        for (;;) {
            if (!connection_condition_.wait_until(lock, deadline, [this] {
                    return draining_ || stopped_ ||
                           (connection_ && connection_->connected());
                })) {
                return base::Status(base::StatusCode::kDeadlineExceeded,
                                    "Timed out waiting for RPC connection");
            }
            if (draining_) {
                return base::Status(base::StatusCode::kUnavailable,
                                    "RPC connection is draining (server sent GOAWAY)");
            }
            if (stopped_) {
                return base::Status(base::StatusCode::kUnavailable,
                                    "RPC connection is unavailable");
            }
            if (connection_ && connection_->connected()) {
                break;
            }
            // The connection flapped between the predicate check and here
            // (connected() is read from the loop thread). Wait for the next
            // connection instead of failing a call that still has deadline
            // budget left.
            if (std::chrono::steady_clock::now() >= deadline) {
                return base::Status(base::StatusCode::kDeadlineExceeded,
                                    "Timed out waiting for RPC connection");
            }
        }
    }

    auto started = beginCall(std::move(service), std::move(method), std::move(payload),
                             deadline, {}, std::move(options));
    started.pending->wait();
    return started.pending->result();
}

RpcCallHandle RpcChannel::callAsync(std::string service, std::string method,
                                    std::string payload,
                                    std::chrono::milliseconds timeout,
                                    RpcCallback callback, RpcCallOptions options) {
    if (!callback) {
        return {};
    }
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    return beginCall(std::move(service), std::move(method), std::move(payload), deadline,
                     std::move(callback), std::move(options))
        .handle;
}

coroutine::Task<base::Result<RpcResponse>> RpcChannel::coCall(
    std::string service, std::string method, std::string payload,
    std::chrono::milliseconds timeout, RpcCallOptions options) {
    co_return co_await RpcCallAwaitable(shared_from_this(), std::move(service),
                                        std::move(method), std::move(payload), timeout,
                                        std::move(options));
}

void RpcChannel::setConnectionStateCallback(ConnectionStateCallback callback) {
    std::lock_guard lock(connection_mutex_);
    connection_state_callback_ = std::move(callback);
}

void RpcChannel::setReconnectBackoff(std::chrono::milliseconds initial_delay,
                                     std::chrono::milliseconds maximum_delay,
                                     double multiplier) {
    net::ReconnectOptions options;
    options.enabled = true;
    options.initial_delay = initial_delay;
    options.maximum_delay = maximum_delay;
    options.multiplier = multiplier;
    client_->setReconnectOptions(options);
}

base::Status RpcChannel::validateRetryOptions(const RpcRetryOptions& options) {
    if (options.max_attempts == 0U) {
        return {base::StatusCode::kInvalidArgument,
                "retry max_attempts must be at least 1"};
    }
    if (options.initial_delay <= std::chrono::milliseconds::zero()) {
        return {base::StatusCode::kInvalidArgument,
                "retry initial_delay must be positive"};
    }
    if (options.maximum_delay < options.initial_delay) {
        return {base::StatusCode::kInvalidArgument,
                "retry maximum_delay must be >= initial_delay"};
    }
    if (!(options.multiplier >= 1.0)) {
        return {base::StatusCode::kInvalidArgument,
                "retry multiplier must be >= 1.0"};
    }
    if (!(options.jitter_ratio >= 0.0) || !(options.jitter_ratio <= 1.0)) {
        return {base::StatusCode::kInvalidArgument,
                "retry jitter_ratio must be within [0, 1]"};
    }
    return base::Status::okStatus();
}

base::Status RpcChannel::setRetryOptions(RpcRetryOptions options) {
    const auto status = validateRetryOptions(options);
    if (!status.ok()) {
        return status;
    }
    std::lock_guard lock(connection_mutex_);
    retry_options_ = options;
    return base::Status::okStatus();
}

RpcRetryOptions RpcChannel::currentRetryOptions() const {
    std::lock_guard lock(connection_mutex_);
    return retry_options_;
}

base::Status RpcChannel::setRetryThrottling(RetryThrottleOptions options) {
    const auto status = validateRetryThrottleOptions(options);
    if (!status.ok()) {
        return status;
    }
    std::shared_ptr<RetryThrottler> throttler;
    if (options.enabled) {
        throttler = std::make_shared<RetryThrottler>(options.max_tokens, options.token_ratio);
    }
    std::lock_guard lock(connection_mutex_);
    retry_throttler_ = std::move(throttler);
    return base::Status::okStatus();
}

void RpcChannel::setRetryThrottler(std::shared_ptr<RetryThrottler> throttler) {
    std::lock_guard lock(connection_mutex_);
    retry_throttler_ = std::move(throttler);
}

std::shared_ptr<RetryThrottler> RpcChannel::currentRetryThrottler() const {
    std::lock_guard lock(connection_mutex_);
    return retry_throttler_;
}

bool RpcChannel::isStopped() const {
    std::lock_guard lock(connection_mutex_);
    return stopped_;
}

base::Status RpcChannel::setHeartbeatOptions(HeartbeatOptions options) {
    constexpr auto kMinimumInterval = std::chrono::milliseconds(50);
    if (options.idle_interval <= kMinimumInterval) {
        return {base::StatusCode::kInvalidArgument,
                "heartbeat idle_interval must be at least 50ms"};
    }
    if (options.pong_timeout <= std::chrono::milliseconds::zero()) {
        return {base::StatusCode::kInvalidArgument, "heartbeat pong_timeout must be positive"};
    }

    std::lock_guard lock(connection_mutex_);
    if (connection_ && connection_->connected()) {
        return {base::StatusCode::kInvalidArgument,
                "heartbeat options cannot change while the connection is active; "
                "call setHeartbeatOptions before connect()"};
    }
    heartbeat_options_ = std::move(options);
    return base::Status::okStatus();
}

void RpcChannel::startHeartbeatInLoop() {
    loop_->assertInLoopThread();
    if (!heartbeat_options_.enabled || heartbeat_started_) {
        return;
    }
    heartbeat_started_ = true;
    last_receive_time_ = std::chrono::steady_clock::now();
    awaiting_pong_since_ = {};
    heartbeat_awaiting_pong_.store(false);

    const std::weak_ptr<RpcChannel> weak_self = weak_from_this();
    heartbeat_timer_ = loop_->runEvery(heartbeat_options_.idle_interval, [weak_self] {
        if (auto self = weak_self.lock()) {
            self->onHeartbeatTick();
        }
    });
}

void RpcChannel::stopHeartbeatInLoop() {
    loop_->assertInLoopThread();
    if (!heartbeat_started_) {
        return;
    }
    heartbeat_started_ = false;
    if (heartbeat_timer_.valid()) {
        loop_->cancel(heartbeat_timer_);
        heartbeat_timer_ = {};
    }
    awaiting_pong_since_ = {};
    heartbeat_awaiting_pong_.store(false);
}

void RpcChannel::onHeartbeatTick() {
    loop_->assertInLoopThread();
    if (!heartbeat_started_) {
        return;
    }

    net::TcpConnectionPtr connection;
    {
        std::lock_guard lock(connection_mutex_);
        connection = connection_;
    }
    if (!connection || !connection->connected()) {
        // onConnection(false) 会负责 stopHeartbeatInLoop；这里只是防御。
        return;
    }

    const auto now = std::chrono::steady_clock::now();

    // 已有 PING 在飞，检查 PONG 是否超时。
    if (awaiting_pong_since_ != std::chrono::steady_clock::time_point{}) {
        if (now - awaiting_pong_since_ >= heartbeat_options_.pong_timeout) {
            // 半开连接：PING 发出后在 pong_timeout 内没收到任何帧。
            // forceClose 会触发 onConnection(false) -> failAllPending(UNAVAILABLE)，
            // TcpClient 随后按退避重连。
            connection->forceClose();
        }
        return;
    }

    // 空闲超过 idle_interval 才发 PING；有流量时不发。
    if (now - last_receive_time_ < heartbeat_options_.idle_interval) {
        return;
    }

    RpcFrame ping;
    ping.frame_type = FrameType::kPing;
    auto encoded = codec_.encode(ping);
    if (!encoded.ok()) {
        // PING 帧编码失败属于编程错误（limits 配置不合理），直接断连避免静默。
        connection->forceClose();
        return;
    }
    awaiting_pong_since_ = now;
    heartbeat_awaiting_pong_.store(true);
    heartbeat_ping_count_.fetch_add(1);
    connection->send(encoded.value());
}

void RpcChannel::noteFrameReceivedInLoop() {
    loop_->assertInLoopThread();
    last_receive_time_ = std::chrono::steady_clock::now();
    awaiting_pong_since_ = {};
    heartbeat_awaiting_pong_.store(false);
}

void RpcChannel::cancel(std::uint64_t request_id) {
    if (request_id == 0U) {
        return;
    }
    const std::weak_ptr<RpcChannel> weak_self = weak_from_this();
    loop_->queueInLoop([weak_self, request_id] {
        if (auto self = weak_self.lock()) {
            self->cancelInLoop(
                request_id,
                {base::StatusCode::kCancelled, "RPC call cancelled by client"});
        }
    });
}

bool RpcChannel::connected() const {
    std::lock_guard lock(connection_mutex_);
    return connection_ && connection_->connected();
}

bool RpcChannel::draining() const {
    std::lock_guard lock(connection_mutex_);
    return draining_;
}

RpcChannel::StartedCall RpcChannel::beginCall(
    std::string service, std::string method, std::string payload,
    std::chrono::steady_clock::time_point deadline, RpcCallback callback,
    RpcCallOptions options) {
    if (service.empty() || method.empty()) {
        auto pending = std::make_shared<PendingCall>(0U, std::move(callback));
        dispatchStandaloneResult(
            [pending](base::Result<RpcResponse> result) mutable {
                (void)pending->tryComplete(std::move(result));
            },
            base::Status(base::StatusCode::kInvalidArgument,
                         "service and method must not be empty"));
        return {{}, std::move(pending)};
    }
    if (deadline <= std::chrono::steady_clock::now()) {
        auto pending = std::make_shared<PendingCall>(0U, std::move(callback));
        dispatchStandaloneResult(
            [pending](base::Result<RpcResponse> result) mutable {
                (void)pending->tryComplete(std::move(result));
            },
            base::Status(base::StatusCode::kInvalidArgument, "timeout must be positive"));
        return {{}, std::move(pending)};
    }

    const std::uint64_t request_id = next_request_id_.fetch_add(1);
    if (request_id == 0U) {
        auto pending = std::make_shared<PendingCall>(0U, std::move(callback));
        dispatchStandaloneResult(
            [pending](base::Result<RpcResponse> result) mutable {
                (void)pending->tryComplete(std::move(result));
            },
            base::Status(base::StatusCode::kResourceExhausted,
                         "request_id space exhausted; recreate RpcChannel"));
        return {{}, std::move(pending)};
    }

    auto pending = std::make_shared<PendingCall>(request_id, std::move(callback));
    const auto insert_status = pending_calls_.insert(pending);
    if (!insert_status.ok()) {
        dispatchStandaloneResult(
            [pending](base::Result<RpcResponse> result) mutable {
                (void)pending->tryComplete(std::move(result));
            },
            insert_status);
        return {{}, std::move(pending)};
    }

    const std::weak_ptr<RpcChannel> weak_self = weak_from_this();
    loop_->queueInLoop(
        [weak_self, request_id, pending, service = std::move(service),
         method = std::move(method), payload = std::move(payload), deadline,
         options = std::move(options)]() mutable {
            if (auto self = weak_self.lock()) {
                self->startCallInLoop(request_id, pending, std::move(service),
                                      std::move(method), std::move(payload), deadline,
                                      std::move(options));
            } else {
                (void)pending->tryComplete(base::Status(
                    base::StatusCode::kUnavailable, "RpcChannel no longer exists"));
            }
        });

    return {RpcCallHandle(weak_from_this(), request_id), std::move(pending)};
}

void RpcChannel::startCallInLoop(std::uint64_t request_id,
                                 const std::shared_ptr<PendingCall>& pending,
                                 std::string service, std::string method,
                                 std::string payload,
                                 std::chrono::steady_clock::time_point deadline,
                                 RpcCallOptions options) {
    loop_->assertInLoopThread();
    if (pending_calls_.find(request_id) != pending) {
        return;
    }

    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
        if (pending_calls_.eraseIfSame(request_id, pending)) {
            completePending(pending, base::Status(base::StatusCode::kDeadlineExceeded,
                                                  "RPC deadline exceeded"));
        }
        return;
    }

    RetryContext context;
    context.service = std::move(service);
    context.method = std::move(method);
    context.payload = std::move(payload);
    context.deadline = deadline;
    context.options = std::move(options);
    context.attempt = 1;
    retry_contexts_[request_id] = std::move(context);

    // deadline 是整次逻辑调用的总预算：定时器只在首次尝试时布防一次，
    // 覆盖所有重试尝试与退避等待。
    const std::weak_ptr<RpcChannel> weak_self = weak_from_this();
    const std::weak_ptr<PendingCall> weak_pending = pending;
    const auto timer_id = loop_->runAt(deadline, [weak_self, weak_pending, request_id] {
        auto self = weak_self.lock();
        auto expected = weak_pending.lock();
        if (self && expected) {
            self->onClientDeadline(request_id, expected);
        }
    });
    pending->setTimerId(timer_id);

    sendAttemptInLoop(request_id, pending);
}

void RpcChannel::sendAttemptInLoop(std::uint64_t request_id,
                                   const std::shared_ptr<PendingCall>& pending) {
    loop_->assertInLoopThread();
    auto context_it = retry_contexts_.find(request_id);
    if (context_it == retry_contexts_.end() ||
        pending_calls_.find(request_id) != pending) {
        return;
    }
    RetryContext& context = context_it->second;

    net::TcpConnectionPtr connection;
    bool draining = false;
    {
        std::lock_guard lock(connection_mutex_);
        connection = connection_;
        draining = draining_;
    }
    if (!connection || !connection->connected()) {
        if (pending_calls_.eraseIfSame(request_id, pending)) {
            handleTransportFailure(
                pending, base::Status(base::StatusCode::kUnavailable,
                                      "RPC connection unavailable when asynchronous call started"));
        }
        return;
    }
    if (draining) {
        // GOAWAY was received on this connection: the server will not process
        // new REQUESTs. Treat it like a transport failure, so an idempotent
        // call may retry after the connection is replaced, while a
        // non-idempotent one fails fast with UNAVAILABLE.
        if (pending_calls_.eraseIfSame(request_id, pending)) {
            handleTransportFailure(
                pending, base::Status(base::StatusCode::kUnavailable,
                                      "RPC connection is draining (server sent GOAWAY)"));
        }
        return;
    }

    const auto now = std::chrono::steady_clock::now();
    if (now >= context.deadline) {
        if (pending_calls_.eraseIfSame(request_id, pending)) {
            sendCancelFrame(request_id);
            completePending(pending, base::Status(base::StatusCode::kDeadlineExceeded,
                                                  "RPC deadline exceeded"));
        }
        return;
    }

    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
        context.deadline - now);
    const auto bounded_timeout = std::min<std::uint64_t>(
        static_cast<std::uint64_t>(std::max<std::int64_t>(remaining.count(), 1)),
        std::numeric_limits<std::uint32_t>::max());

    RequestMeta metadata;
    metadata.service = context.service;
    metadata.method = context.method;
    metadata.remaining_timeout_ms = static_cast<std::uint32_t>(bounded_timeout);
    metadata.trace_id = context.options.trace_id;
    metadata.idempotent = context.options.idempotent;
    metadata.caller = context.options.caller;

    auto encoded_metadata = MetadataCodec::encodeRequest(metadata);
    if (!encoded_metadata.ok()) {
        if (pending_calls_.eraseIfSame(request_id, pending)) {
            completePending(pending, encoded_metadata.status());
        }
        return;
    }

    RpcFrame request;
    request.frame_type = FrameType::kRequest;
    request.request_id = request_id;
    request.metadata = std::move(encoded_metadata).value();
    request.payload = context.payload;

    auto encoded_frame = codec_.encode(request);
    if (!encoded_frame.ok()) {
        if (pending_calls_.eraseIfSame(request_id, pending)) {
            completePending(pending, encoded_frame.status());
        }
        return;
    }

    connection->send(encoded_frame.value());
}

void RpcChannel::retryAttemptInLoop(std::uint64_t request_id,
                                    const std::shared_ptr<PendingCall>& pending) {
    loop_->assertInLoopThread();
    if (pending_calls_.find(request_id) != pending) {
        // 退避期间被取消、超时或连接关闭的失败路径已经终结。
        return;
    }
    auto context_it = retry_contexts_.find(request_id);
    if (context_it == retry_contexts_.end()) {
        return;
    }
    if (!context_it->second.retry_scheduled) {
        // Stale timer for a call whose retry state was already replaced or
        // completed; never send a second attempt from an old timer.
        return;
    }
    context_it->second.retry_scheduled = false;
    if (std::chrono::steady_clock::now() >= context_it->second.deadline) {
        if (pending_calls_.eraseIfSame(request_id, pending)) {
            completePending(pending, base::Status(base::StatusCode::kDeadlineExceeded,
                                                  "RPC deadline exceeded"));
        }
        return;
    }
    ++context_it->second.attempt;
    sendAttemptInLoop(request_id, pending);
}

void RpcChannel::handleTransportFailure(const std::shared_ptr<PendingCall>& pending,
                                        const base::Status& status) {
    loop_->assertInLoopThread();
    const std::uint64_t request_id = pending->requestId();
    auto context_it = retry_contexts_.find(request_id);
    if (context_it == retry_contexts_.end()) {
        // beginCall() inserts the pending call from the caller thread, but the
        // queued startCallInLoop() task (which creates the retry context) may
        // not have run yet when a connection close is processed on the loop
        // thread. Put the call back so startCallInLoop() can arm its deadline
        // and observe the dead connection itself; otherwise an idempotent call
        // would lose its retry budget to this ordering race.
        (void)pending_calls_.insert(pending);
        return;
    }
    RetryContext& context = context_it->second;
    if (context.retry_scheduled) {
        // This call is already waiting in retry backoff and was not in flight
        // on the connection that just died. failAllPending() took it out of
        // pending_calls_ (it stays there during backoff so cancel/deadline
        // work); put it back and keep the existing timer. Treating this as a
        // second failure would arm another timer and send the same request_id
        // twice on the next connection, which the server rejects as a
        // duplicate request_id.
        (void)pending_calls_.insert(pending);
        return;
    }

    const RpcRetryOptions retry_options = currentRetryOptions();
    const auto now = std::chrono::steady_clock::now();

    // 令牌桶：每次传输层失败都扣令牌；只有令牌高于阈值才允许重试。
    // 返回 false 表示令牌已降到阈值以下，本次失败不能再重试。
    bool throttle_allows_retry = true;
    if (const auto throttler = currentRetryThrottler()) {
        throttle_allows_retry = throttler->recordFailure();
    }

    const bool has_retry_budget = context.options.idempotent && !isStopped() &&
                                  context.attempt < retry_options.max_attempts &&
                                  now < context.deadline;
    if (has_retry_budget && !throttle_allows_retry) {
        ++retry_throttled_count_;
    }
    const bool can_retry = has_retry_budget && throttle_allows_retry;
    if (can_retry) {
        const auto base_delay = retryDelayBeforeAttempt(context.attempt + 1, retry_options);
        const auto delay = base::applyJitter(base_delay, retry_options.jitter_ratio);
        if (now + delay < context.deadline && pending_calls_.insert(pending).ok()) {
            // 重试期间 pending 保持在 pending_calls_ 中：handle.cancel() 仍然能
            // 取消退避中的调用，晚到的响应也不会与下一次尝试混淆。
            // retry_scheduled 保证同一逻辑调用只存在一个重试定时器；退避期间
            // 连接再次关闭时 handleTransportFailure 只把调用放回表里。
            ++retry_attempt_count_;
            context.retry_scheduled = true;
            const std::weak_ptr<RpcChannel> weak_self = weak_from_this();
            loop_->runAfter(delay, [weak_self, request_id, pending] {
                if (auto self = weak_self.lock()) {
                    self->retryAttemptInLoop(request_id, pending);
                }
            });
            return;
        }
    }
    completePending(pending, status);
}

void RpcChannel::onClientDeadline(std::uint64_t request_id,
                                  const std::shared_ptr<PendingCall>& expected) {
    loop_->assertInLoopThread();
    if (!pending_calls_.eraseIfSame(request_id, expected)) {
        return;
    }
    sendCancelFrame(request_id);
    completePending(expected,
                    base::Status(base::StatusCode::kDeadlineExceeded,
                                 "RPC deadline exceeded"));
}

void RpcChannel::cancelInLoop(std::uint64_t request_id, base::Status status) {
    loop_->assertInLoopThread();
    auto pending = pending_calls_.take(request_id);
    if (!pending) {
        return;
    }
    sendCancelFrame(request_id);
    completePending(pending, std::move(status));
}

void RpcChannel::completePending(const std::shared_ptr<PendingCall>& pending,
                                 base::Result<RpcResponse> result) {
    loop_->assertInLoopThread();
    const auto context_it = retry_contexts_.find(pending->requestId());
    if (context_it != retry_contexts_.end()) {
        if (result.ok()) {
            if (context_it->second.attempt > 1U) {
                ++retry_success_count_;
            }
            if (const auto throttler = currentRetryThrottler()) {
                throttler->recordSuccess();
            }
        }
        retry_contexts_.erase(context_it);
    }
    const auto timer_id = pending->takeTimerId();
    if (timer_id.valid()) {
        loop_->cancel(timer_id);
    }
    (void)pending->tryComplete(std::move(result));
}

void RpcChannel::sendCancelFrame(std::uint64_t request_id) {
    net::TcpConnectionPtr connection;
    {
        std::lock_guard lock(connection_mutex_);
        connection = connection_;
    }
    if (!connection || !connection->connected()) {
        return;
    }

    RpcFrame cancel_frame;
    cancel_frame.frame_type = FrameType::kCancel;
    cancel_frame.request_id = request_id;
    auto encoded = codec_.encode(cancel_frame);
    if (encoded.ok()) {
        connection->send(encoded.value());
    }
}

void RpcChannel::failAllPending(const base::Status& status,
                                bool retryable_transport_failure) {
    auto calls = pending_calls_.takeAll();
    if (calls.empty()) {
        return;
    }

    if (loop_->isInLoopThread()) {
        if (retryable_transport_failure) {
            for (const auto& call : calls) {
                handleTransportFailure(call, status);
            }
        } else {
            for (const auto& call : calls) {
                completePending(call, status);
            }
        }
        return;
    }

    // 非 loop 线程只在析构路径出现：此时 retry_contexts_ 已被清空且不应重试。
    auto complete_all = [loop = loop_, calls = std::move(calls), status]() mutable {
        for (const auto& call : calls) {
            const auto timer_id = call->takeTimerId();
            if (timer_id.valid()) {
                loop->cancel(timer_id);
            }
            (void)call->tryComplete(status);
        }
    };
    loop_->queueInLoop(std::move(complete_all));
}

void RpcChannel::dispatchStandaloneResult(RpcCallback callback,
                                          base::Result<RpcResponse> result) {
    loop_->queueInLoop(
        [callback = std::move(callback), result = std::move(result)]() mutable {
            if (callback) {
                callback(std::move(result));
            }
        });
}

void RpcChannel::onConnection(const net::TcpConnectionPtr& connection) {
    ConnectionStateCallback state_callback;
    const bool is_connected = connection->connected();
    if (is_connected) {
        std::lock_guard lock(connection_mutex_);
        connection_ = connection;
        draining_ = false;
        state_callback = connection_state_callback_;
    } else {
        std::lock_guard lock(connection_mutex_);
        if (connection_ == connection) {
            connection_.reset();
            draining_ = false;
        }
        state_callback = connection_state_callback_;
    }
    connection_condition_.notify_all();

    // 心跳生命周期跟随连接：建立即启、断开即停。
    // onConnection 在 EventLoop 线程中被调用，可以直接操作心跳状态。
    if (is_connected) {
        startHeartbeatInLoop();
    } else {
        stopHeartbeatInLoop();
    }

    if (state_callback) {
        state_callback(is_connected);
    }
    if (!is_connected) {
        failAllPending({base::StatusCode::kUnavailable, "RPC TCP connection closed"},
                       true);
    }
}

void RpcChannel::onMessage(const net::TcpConnectionPtr& connection, net::Buffer* input,
                           net::Timestamp receive_time) {
    (void)receive_time;
    while (true) {
        auto decode_result = codec_.tryDecode(input);
        if (!decode_result.ok()) {
            failAllPending(decode_result.status(), false);
            connection->forceClose();
            return;
        }
        if (decode_result.value().state == DecodeState::kNeedMoreData) {
            return;
        }
        // 任何完整帧都算活跃信号，刷新心跳空闲计时并清除 PONG 等待。
        noteFrameReceivedInLoop();
        handleFrame(std::move(*decode_result.value().frame));
    }
}

void RpcChannel::handleFrame(RpcFrame frame) {
    if (frame.frame_type == FrameType::kPong) {
        // PONG 的作用已在 noteFrameReceivedInLoop 中体现（刷新计时、清等待）。
        return;
    }
    if (frame.frame_type == FrameType::kGoAway) {
        // Server graceful drain: stop sending new calls on this connection,
        // but keep it open so in-flight RESPONSEs can still be received. The
        // server closes the connection once in-flight calls finish; that
        // triggers the usual onConnection(false) reconnect/retry path.
        {
            std::lock_guard lock(connection_mutex_);
            draining_ = true;
        }
        connection_condition_.notify_all();
        return;
    }
    if (frame.frame_type != FrameType::kResponse) {
        // A client connection must only ever carry RESPONSE, PONG and GOAWAY
        // frames. Anything else means the peer is not speaking the client side
        // of the protocol (misconfigured peer, version skew, or a corrupted
        // stream). The connection state can no longer be trusted, so fail
        // every pending call and drop the connection instead of silently
        // reusing it. This mirrors RpcServer::onMessage, which force-closes
        // on any decode error.
        failAllPending({base::StatusCode::kProtocolError,
                        "Client received a frame other than RESPONSE/PONG/GOAWAY"},
                       false);
        if (connection_) {
            connection_->forceClose();
        }
        return;
    }

    auto pending_call = pending_calls_.take(frame.request_id);
    if (!pending_call) {
        // 超时或取消后的迟到响应必须被忽略，不能完成其他请求。
        return;
    }

    auto metadata_result = MetadataCodec::decodeResponse(frame.metadata);
    if (!metadata_result.ok()) {
        completePending(pending_call, metadata_result.status());
        return;
    }

    RpcResponse response;
    response.metadata = std::move(metadata_result.value());
    response.payload = std::move(frame.payload);
    if (response.metadata.status_code == base::StatusCode::kOk) {
        completePending(pending_call, std::move(response));
    } else {
        completePending(pending_call,
                        base::Status(response.metadata.status_code,
                                     response.metadata.error_message));
    }
}

}  // namespace mmrpc::rpc
