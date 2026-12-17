#include "mmrpc/rpc/rpc_server.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <functional>
#include <iostream>
#include <latch>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <utility>

#include "mmrpc/net/buffer.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/tcp_connection.h"
#include "mmrpc/rpc/metadata_codec.h"

namespace mmrpc::rpc {

namespace {

std::string escapeLabelValue(std::string_view value) {
    std::string escaped;
    escaped.reserve(value.size());
    for (const char ch : value) {
        switch (ch) {
            case '\\':
                escaped += "\\\\";
                break;
            case '"':
                escaped += "\\\"";
                break;
            case '\n':
                escaped += "\\n";
                break;
            default:
                escaped += ch;
                break;
        }
    }
    return escaped;
}

std::string formatSeconds(std::uint64_t microseconds) {
    char buffer[32];
    std::snprintf(buffer, sizeof(buffer), "%.6g",
                  static_cast<double>(microseconds) / 1'000'000.0);
    return buffer;
}

std::string formatSecondsFromMilliseconds(double milliseconds) {
    char buffer[48];
    std::snprintf(buffer, sizeof(buffer), "%.12g", milliseconds / 1000.0);
    return buffer;
}

std::string formatMilliseconds(double milliseconds) {
    char buffer[32];
    std::snprintf(buffer, sizeof(buffer), "%.3f", milliseconds);
    return buffer;
}

}  // namespace

RpcServer::RpcServer(net::EventLoop* loop, const net::InetAddress& listen_address,
                     std::string name, CodecLimits limits)
    : loop_(loop), codec_(limits), tcp_server_(loop, listen_address, std::move(name)) {
    const auto lifetime = lifetime_;
    tcp_server_.setConnectionCallback(
        [this, lifetime](const net::TcpConnectionPtr& connection) {
            std::shared_lock lock(lifetime->mutex);
            if (lifetime->alive) {
                onConnection(connection);
            }
        });
    tcp_server_.setMessageCallback(
        [this, lifetime](const net::TcpConnectionPtr& connection, net::Buffer* input,
                         net::Timestamp receive_time) {
            std::shared_lock lock(lifetime->mutex);
            if (lifetime->alive) {
                onMessage(connection, input, receive_time);
            } else {
                input->retrieveAll();
            }
        });
    installHighWaterCallback(connection_high_water_mark_);
}

RpcServer::~RpcServer() {
    // Stop the admin endpoint first: its handler reads this server's metrics and
    // must not run while members are being torn down.
    if (admin_server_) {
        admin_server_->stop();
        admin_server_.reset();
    }

    // First stop callbacks from entering server code, then signal every active
    // handler before joining the worker pool. Cooperative handlers must be able
    // to observe cancellation while destruction is waiting for them to drain.
    {
        std::unique_lock lock(lifetime_->mutex);
        lifetime_->alive = false;
    }

    std::vector<std::shared_ptr<ServerCallState>> remaining;
    {
        std::lock_guard lock(active_calls_mutex_);
        remaining.reserve(active_calls_.size());
        for (auto& [key, state] : active_calls_) {
            (void)key;
            remaining.push_back(state);
        }
    }
    for (const auto& state : remaining) {
        (void)state->cancellation_source.requestCancellation();
        if (state->deadline_timer.valid()) {
            state->owner_loop->cancel(state->deadline_timer);
        }
    }

    if (worker_pool_) {
        worker_pool_->stop();
    }

    {
        std::lock_guard lock(active_calls_mutex_);
        active_calls_.clear();
    }
}

void RpcServer::setThreadCount(int thread_count) { tcp_server_.setThreadCount(thread_count); }

void RpcServer::setWorkerThreadCount(std::size_t thread_count) {
    if (started_.load()) {
        throw std::logic_error("RpcServer worker thread count cannot change after start");
    }
    if (thread_count == 0U) {
        throw std::invalid_argument("Worker thread count must be positive");
    }
    worker_thread_count_ = thread_count;
}

void RpcServer::setWorkerQueueCapacity(std::size_t queue_capacity) {
    if (started_.load()) {
        throw std::logic_error("RpcServer worker queue capacity cannot change after start");
    }
    if (queue_capacity == 0U) {
        throw std::invalid_argument("Worker queue capacity must be positive");
    }
    worker_queue_capacity_ = queue_capacity;
}

void RpcServer::setMaxConcurrentCalls(std::size_t max_calls) {
    max_concurrent_calls_.store(max_calls);
}

void RpcServer::setConnectionHighWaterMark(std::size_t bytes) {
    if (started_.load()) {
        throw std::logic_error(
            "RpcServer connection high water mark cannot change after start");
    }
    if (bytes == 0U) {
        throw std::invalid_argument("connection high water mark must be positive");
    }
    connection_high_water_mark_ = bytes;
    installHighWaterCallback(bytes);
}

void RpcServer::installHighWaterCallback(std::size_t high_water_mark) {
    const auto lifetime = lifetime_;
    tcp_server_.setHighWaterMarkCallback(
        [this, lifetime](const net::TcpConnectionPtr& connection, std::size_t buffered) {
            (void)buffered;
            std::shared_lock lock(lifetime->mutex);
            if (!lifetime->alive) {
                return;
            }
            // Output is backing up: stop reading new requests from this peer
            // until TcpConnection drains its output buffer.
            connection->pauseReading();
            ++read_pauses_;
        },
        high_water_mark);
}

void RpcServer::setAdminPort(std::uint16_t port, std::string bind_address) {
    if (started_.load()) {
        throw std::logic_error("RpcServer admin port cannot change after start");
    }
    admin_port_ = port;
    admin_bind_address_ = std::move(bind_address);
}

base::Status RpcServer::registerMethod(std::string service, std::string method,
                                       RpcServiceRegistry::MethodHandler handler) {
    return registry_.registerMethod(std::move(service), std::move(method),
                                    std::move(handler));
}

void RpcServer::start() {
    if (started_.exchange(true)) {
        return;
    }

    worker_pool_ = std::make_unique<base::WorkerPool>(
        worker_thread_count_, worker_queue_capacity_, "rpc-worker");
    const auto status = worker_pool_->start();
    if (!status.ok()) {
        started_.store(false);
        worker_pool_.reset();
        throw std::runtime_error("Failed to start RpcServer WorkerPool: " + status.toString());
    }
    tcp_server_.start();
    if (admin_port_ != 0U) {
        admin_server_ = std::make_unique<AdminServer>(
            [this](const HttpRequest& request) { return handleAdminRequest(request); },
            admin_bind_address_, admin_port_);
        admin_server_->start();
    }
}

void RpcServer::stopAccepting() {
    tcp_server_.stopAccepting();
}

void RpcServer::startDrain() {
    if (loop_->isInLoopThread()) {
        startDrainInLoop();
        return;
    }
    const auto lifetime = lifetime_;
    loop_->queueInLoop([this, lifetime] {
        std::shared_lock lock(lifetime->mutex);
        if (lifetime->alive) {
            startDrainInLoop();
        }
    });
}

RpcServer::DrainReport RpcServer::drain(std::chrono::milliseconds timeout) {
    const auto start = std::chrono::steady_clock::now();
    if (timeout < std::chrono::milliseconds::zero()) {
        timeout = std::chrono::milliseconds::zero();
    }

    if (loop_->isInLoopThread()) {
        // Blocking here would stall the base loop that closes connections and
        // removes them from TcpServer, so only initiate the drain.
        startDrainInLoop();
        DrainReport report;
        report.remaining_calls = activeCallCount();
        report.remaining_connections = live_connections_.load();
        report.completed =
            report.remaining_calls == 0U && report.remaining_connections == 0U;
        return report;
    }

    {
        std::latch started{1};
        const auto lifetime = lifetime_;
        loop_->queueInLoop([this, lifetime, &started] {
            std::shared_lock lock(lifetime->mutex);
            if (lifetime->alive) {
                startDrainInLoop();
            }
            started.count_down();
        });
        started.wait();
    }

    const auto deadline = start + timeout;
    std::unique_lock lock(drain_mutex_);
    while (true) {
        if (activeCallCount() == 0U && live_connections_.load() == 0U) {
            break;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            break;
        }
        const auto observed_generation = drain_generation_;
        (void)drain_condition_.wait_until(lock, deadline, [this, observed_generation] {
            return drain_generation_ != observed_generation;
        });
    }

    DrainReport report;
    report.remaining_calls = activeCallCount();
    report.remaining_connections = live_connections_.load();
    report.completed = report.remaining_calls == 0U && report.remaining_connections == 0U;
    report.elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start);
    lock.unlock();

    if (!report.completed) {
        // Timeout: cooperatively cancel what is still running and force-close
        // connections that did not drain. Handlers that ignore cancellation
        // are joined later by ~RpcServer's worker_pool_->stop().
        std::vector<std::shared_ptr<ServerCallState>> remaining;
        {
            std::lock_guard call_lock(active_calls_mutex_);
            remaining.reserve(active_calls_.size());
            for (auto& [key, state] : active_calls_) {
                (void)key;
                remaining.push_back(state);
            }
            active_calls_.clear();
        }
        const auto observed_at = std::chrono::steady_clock::now();
        for (const auto& state : remaining) {
            recordCallOutcome(*state, false, observed_at);
            (void)state->cancellation_source.requestCancellation();
            if (state->deadline_timer.valid()) {
                state->owner_loop->cancel(state->deadline_timer);
            }
        }

        const auto lifetime = lifetime_;
        loop_->queueInLoop([this, lifetime] {
            std::shared_lock guard(lifetime->mutex);
            if (!lifetime->alive) {
                return;
            }
            for (const auto& connection : tcp_server_.connectionsSnapshot()) {
                connection->forceClose();
            }
        });
        notifyDrainProgress();
    }
    return report;
}

void RpcServer::startDrainInLoop() {
    loop_->assertInLoopThread();
    if (draining_.exchange(true)) {
        return;
    }
    tcp_server_.stopAccepting();

    RpcFrame goaway;
    goaway.frame_type = FrameType::kGoAway;
    auto encoded = codec_.encode(goaway);
    if (encoded.ok()) {
        for (const auto& connection : tcp_server_.connectionsSnapshot()) {
            connection->send(encoded.value());
        }
    } else {
        std::cerr << "Failed to encode GOAWAY frame: " << encoded.status().toString()
                  << '\n';
    }

    if (activeCallCount() == 0U) {
        closeDrainedConnectionsInLoop();
    }
    notifyDrainProgress();
}

void RpcServer::sendGoAway(const net::TcpConnectionPtr& connection) {
    RpcFrame goaway;
    goaway.frame_type = FrameType::kGoAway;
    auto encoded = codec_.encode(goaway);
    if (encoded.ok()) {
        connection->send(encoded.value());
    }
}

void RpcServer::closeDrainedConnectionsInLoop() {
    loop_->assertInLoopThread();
    if (!draining_.load() || activeCallCount() != 0U) {
        return;
    }
    for (const auto& connection : tcp_server_.connectionsSnapshot()) {
        // Half-close: FIN is sent after already queued responses are flushed.
        connection->shutdown();
    }
}

void RpcServer::maybeCloseDrainedConnections() {
    if (!draining_.load() || activeCallCount() != 0U) {
        notifyDrainProgress();
        return;
    }
    const auto lifetime = lifetime_;
    loop_->queueInLoop([this, lifetime] {
        std::shared_lock lock(lifetime->mutex);
        if (lifetime->alive) {
            closeDrainedConnectionsInLoop();
        }
    });
    notifyDrainProgress();
}

void RpcServer::notifyDrainProgress() {
    {
        std::lock_guard lock(drain_mutex_);
        ++drain_generation_;
    }
    drain_condition_.notify_all();
}

void RpcServer::onConnection(const net::TcpConnectionPtr& connection) {
    if (connection->connected()) {
        ++live_connections_;
        if (draining_.load()) {
            // Connection may have been accepted racing with startDrain(); the
            // GOAWAY broadcast in startDrainInLoop could not send to a
            // still-connecting socket, so send it once the connection is up.
            sendGoAway(connection);
            if (activeCallCount() == 0U) {
                connection->shutdown();
            }
        }
        return;
    }

    cancelConnectionCalls(connection);
    std::size_t current = live_connections_.load();
    while (current > 0U &&
           !live_connections_.compare_exchange_weak(current, current - 1U)) {
    }
    notifyDrainProgress();
}

std::size_t RpcServer::activeCallCount() const {
    std::lock_guard lock(active_calls_mutex_);
    return active_calls_.size();
}

std::size_t RpcServer::CallKeyHash::operator()(const CallKey& key) const noexcept {
    const auto pointer_hash = std::hash<const net::TcpConnection*>{}(key.connection);
    const auto request_hash = std::hash<std::uint64_t>{}(key.request_id);
    return pointer_hash ^ (request_hash + 0x9e3779b9U + (pointer_hash << 6U) +
                           (pointer_hash >> 2U));
}

void RpcServer::onMessage(const net::TcpConnectionPtr& connection, net::Buffer* input,
                          net::Timestamp receive_time) {
    (void)receive_time;
    while (true) {
        auto decode_result = codec_.tryDecode(input);
        if (!decode_result.ok()) {
            std::cerr << "Connection " << connection->name()
                      << " received invalid RPC frame: " << decode_result.status().toString()
                      << '\n';
            connection->forceClose();
            return;
        }
        if (decode_result.value().state == DecodeState::kNeedMoreData) {
            return;
        }
        handleFrame(connection, std::move(*decode_result.value().frame));
    }
}

void RpcServer::handleFrame(const net::TcpConnectionPtr& connection, RpcFrame frame) {
    if (frame.frame_type == FrameType::kPing) {
        frame.frame_type = FrameType::kPong;
        frame.metadata.clear();
        frame.payload.clear();
        auto encoded = codec_.encode(frame);
        if (encoded.ok()) {
            connection->send(encoded.value());
        } else {
            connection->forceClose();
        }
        return;
    }

    if (frame.frame_type == FrameType::kCancel) {
        handleCancel(connection, frame.request_id);
        return;
    }

    if (frame.frame_type != FrameType::kRequest) {
        // A well-encoded frame of the wrong type for the server role (RESPONSE,
        // PONG, GOAWAY) means the peer is not speaking the client side of the
        // protocol. Mirrors RpcChannel::handleFrame: log and close instead of
        // replying with PROTOCOL_ERROR over a connection we no longer trust.
        std::cerr << "Connection " << connection->name()
                  << " sent role-inappropriate frame type "
                  << frameTypeName(frame.frame_type) << ", closing\n";
        connection->forceClose();
        return;
    }

    handleRequest(connection, std::move(frame));
}

void RpcServer::handleRequest(const net::TcpConnectionPtr& connection, RpcFrame frame) {
    if (draining_.load()) {
        ++rejected_draining_;
        sendResponse(connection, frame.request_id,
                     {base::StatusCode::kUnavailable,
                      "Server is draining and not accepting new requests"},
                     {}, 0);
        return;
    }

    auto metadata_result = MetadataCodec::decodeRequest(frame.metadata);
    if (!metadata_result.ok()) {
        sendResponse(connection, frame.request_id, metadata_result.status(), {}, 0);
        return;
    }

    auto metadata = std::move(metadata_result.value());
    if (metadata.remaining_timeout_ms == 0U) {
        sendResponse(connection, frame.request_id,
                     {base::StatusCode::kDeadlineExceeded,
                      "remaining_timeout_ms was zero when request reached server"},
                     {}, 0);
        return;
    }

    auto state = std::make_shared<ServerCallState>();
    state->key = {connection.get(), frame.request_id};
    state->connection = connection;
    state->owner_loop = connection->loop();
    state->started_at = std::chrono::steady_clock::now();
    state->service = metadata.service;
    state->method = metadata.method;

    const auto insertion = tryInsertActiveCall(state);
    if (insertion == InsertOutcome::kOverloaded) {
        ++rejected_overloaded_;
        sendResponse(connection, frame.request_id,
                     {base::StatusCode::kResourceExhausted,
                      "Server is overloaded: max concurrent calls reached"},
                     {}, 0);
        return;
    }
    if (insertion == InsertOutcome::kDuplicate) {
        sendResponse(connection, frame.request_id,
                     {base::StatusCode::kProtocolError,
                      "Duplicate request_id received on one connection"},
                     {}, 0);
        return;
    }

    RpcRequestContext context;
    context.request_id = frame.request_id;
    context.metadata = std::move(metadata);
    context.peer_address = connection->peerAddress().toIpPort();
    context.cancellation_token = state->cancellation_source.token();
    context.deadline = state->started_at +
                       std::chrono::milliseconds(context.metadata.remaining_timeout_ms);

    const std::weak_ptr<ServerCallState> weak_state = state;
    const auto lifetime = lifetime_;
    state->deadline_timer = state->owner_loop->runAt(
        context.deadline, [this, lifetime, weak_state] {
            std::shared_lock lock(lifetime->mutex);
            if (!lifetime->alive) {
                return;
            }
            if (auto locked = weak_state.lock()) {
                (void)locked->cancellation_source.requestCancellation();
                finishCall(locked,
                           base::Status(base::StatusCode::kDeadlineExceeded,
                                        "Server-side request deadline exceeded"));
            }
        });

    std::string payload = std::move(frame.payload);
    const std::string service = context.metadata.service;
    const std::string method = context.metadata.method;
    const auto submit_status = worker_pool_->submit(
        [this, lifetime, state, context = std::move(context),
         payload = std::move(payload), service, method]() mutable {
            std::optional<base::Result<std::string>> result;
            {
                std::shared_lock lock(lifetime->mutex);
                if (!lifetime->alive) {
                    return;
                }
            }
            result.emplace(
                context.isCancellationRequested()
                    ? base::Result<std::string>(base::Status(
                          base::StatusCode::kCancelled,
                          "Request was cancelled before handler execution"))
                    : registry_.invoke(service, method, payload, context));

            state->owner_loop->queueInLoop(
                [this, lifetime, state, result = std::move(*result)]() mutable {
                    std::shared_lock lock(lifetime->mutex);
                    if (lifetime->alive) {
                        finishCall(state, std::move(result));
                    }
                });
        });

    if (!submit_status.ok()) {
        finishCall(state, submit_status);
    }
}

void RpcServer::handleCancel(const net::TcpConnectionPtr& connection,
                             std::uint64_t request_id) {
    auto state = takeActiveCall(connection, request_id);
    if (!state) {
        return;
    }
    (void)state->cancellation_source.requestCancellation();
    if (state->deadline_timer.valid()) {
        state->owner_loop->cancel(state->deadline_timer);
    }
    const auto now = std::chrono::steady_clock::now();
    recordCallOutcome(*state, false, now);
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
        now - state->started_at);
    sendResponse(connection, request_id,
                 {base::StatusCode::kCancelled, "Request received client CANCEL frame"}, {},
                 static_cast<std::uint64_t>(elapsed.count()));
    maybeCloseDrainedConnections();
}

RpcServer::InsertOutcome RpcServer::tryInsertActiveCall(
    const std::shared_ptr<ServerCallState>& state) {
    const auto max_calls = max_concurrent_calls_.load();
    std::lock_guard lock(active_calls_mutex_);
    if (max_calls > 0U && active_calls_.size() >= max_calls) {
        return InsertOutcome::kOverloaded;
    }
    if (!active_calls_.emplace(state->key, state).second) {
        return InsertOutcome::kDuplicate;
    }
    return InsertOutcome::kInserted;
}

std::shared_ptr<RpcServer::ServerCallState> RpcServer::takeActiveCallIfSame(
    const std::shared_ptr<ServerCallState>& expected) {
    std::lock_guard lock(active_calls_mutex_);
    const auto iterator = active_calls_.find(expected->key);
    if (iterator == active_calls_.end() || iterator->second != expected) {
        return {};
    }
    auto state = iterator->second;
    active_calls_.erase(iterator);
    return state;
}

std::shared_ptr<RpcServer::ServerCallState> RpcServer::takeActiveCall(
    const net::TcpConnectionPtr& connection, std::uint64_t request_id) {
    std::lock_guard lock(active_calls_mutex_);
    const CallKey key{connection.get(), request_id};
    const auto iterator = active_calls_.find(key);
    if (iterator == active_calls_.end()) {
        return {};
    }
    auto state = iterator->second;
    active_calls_.erase(iterator);
    return state;
}

std::vector<std::shared_ptr<RpcServer::ServerCallState>>
RpcServer::takeConnectionCalls(const net::TcpConnectionPtr& connection) {
    std::vector<std::shared_ptr<ServerCallState>> calls;
    std::lock_guard lock(active_calls_mutex_);
    for (auto iterator = active_calls_.begin(); iterator != active_calls_.end();) {
        if (iterator->first.connection == connection.get()) {
            calls.push_back(iterator->second);
            iterator = active_calls_.erase(iterator);
        } else {
            ++iterator;
        }
    }
    return calls;
}

void RpcServer::finishCall(const std::shared_ptr<ServerCallState>& state,
                           base::Result<std::string> result) {
    state->owner_loop->assertInLoopThread();
    if (!takeActiveCallIfSame(state)) {
        return;
    }

    if (state->deadline_timer.valid()) {
        state->owner_loop->cancel(state->deadline_timer);
    }

    const auto connection = state->connection.lock();
    const bool ok = result.ok();
    if (!connection || !connection->connected()) {
        recordCallOutcome(*state, ok, std::chrono::steady_clock::now());
        (void)state->cancellation_source.requestCancellation();
        maybeCloseDrainedConnections();
        return;
    }

    const auto now = std::chrono::steady_clock::now();
    recordCallOutcome(*state, ok, now);
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
        now - state->started_at);
    const auto elapsed_count = static_cast<std::uint64_t>(elapsed.count());

    if (ok) {
        sendResponse(connection, state->key.request_id, base::Status::okStatus(),
                     std::move(result).value(), elapsed_count);
    } else {
        (void)state->cancellation_source.requestCancellation();
        sendResponse(connection, state->key.request_id, result.status(), {},
                     elapsed_count);
    }
    maybeCloseDrainedConnections();
}

void RpcServer::cancelConnectionCalls(const net::TcpConnectionPtr& connection) {
    const auto observed_at = std::chrono::steady_clock::now();
    for (const auto& state : takeConnectionCalls(connection)) {
        recordCallOutcome(*state, false, observed_at);
        (void)state->cancellation_source.requestCancellation();
        if (state->deadline_timer.valid()) {
            state->owner_loop->cancel(state->deadline_timer);
        }
    }
    maybeCloseDrainedConnections();
}

void RpcServer::recordCallOutcome(const ServerCallState& state, bool ok,
                                  std::chrono::steady_clock::time_point observed_at) {
    const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
        observed_at - state.started_at);
    std::lock_guard lock(metrics_mutex_);
    ++total_calls_;
    if (!ok) {
        ++total_errors_;
    }
    const std::string key = state.service + '\x1f' + state.method;
    auto [iterator, inserted] = method_metrics_.try_emplace(key);
    MethodMetrics& entry = iterator->second;
    if (inserted) {
        entry.service = state.service;
        entry.method = state.method;
    }
    ++entry.calls;
    if (!ok) {
        ++entry.errors;
    }
    entry.latency.observe(elapsed);
}

std::vector<RpcServer::MethodStatSnapshot> RpcServer::snapshotMethodsLocked() const {
    std::vector<MethodStatSnapshot> methods;
    methods.reserve(method_metrics_.size());
    for (const auto& [key, entry] : method_metrics_) {
        (void)key;
        MethodStatSnapshot snapshot;
        snapshot.service = entry.service;
        snapshot.method = entry.method;
        snapshot.calls = entry.calls;
        snapshot.errors = entry.errors;
        snapshot.latency = entry.latency.snapshot();
        methods.push_back(std::move(snapshot));
    }
    std::sort(methods.begin(), methods.end(),
              [](const MethodStatSnapshot& lhs, const MethodStatSnapshot& rhs) {
                  if (lhs.service != rhs.service) {
                      return lhs.service < rhs.service;
                  }
                  return lhs.method < rhs.method;
              });
    return methods;
}

RpcServer::ServerStats RpcServer::stats() const {
    ServerStats result;
    {
        std::lock_guard lock(metrics_mutex_);
        result.total_calls = total_calls_;
        result.total_errors = total_errors_;
        result.methods = snapshotMethodsLocked();
    }
    result.rejected_draining = rejected_draining_.load();
    result.rejected_overloaded = rejected_overloaded_.load();
    result.read_pauses = read_pauses_.load();
    result.active_calls = activeCallCount();
    result.live_connections = live_connections_.load();
    result.draining = draining_.load();
    return result;
}

std::string RpcServer::metricsText() const {
    const ServerStats snapshot = stats();
    std::string out;
    out.reserve(4096U + snapshot.methods.size() * 2048U);

    out += "# HELP mmrpc_rpc_calls_total Total RPC calls dispatched to handlers.\n";
    out += "# TYPE mmrpc_rpc_calls_total counter\n";
    out += "mmrpc_rpc_calls_total " + std::to_string(snapshot.total_calls) + "\n";
    out += "# HELP mmrpc_rpc_errors_total RPC calls terminated with a non-OK status.\n";
    out += "# TYPE mmrpc_rpc_errors_total counter\n";
    out += "mmrpc_rpc_errors_total " + std::to_string(snapshot.total_errors) + "\n";
    out += "# HELP mmrpc_rpc_rejected_total Requests rejected before dispatch, by reason.\n";
    out += "# TYPE mmrpc_rpc_rejected_total counter\n";
    out += "mmrpc_rpc_rejected_total{reason=\"draining\"} " +
           std::to_string(snapshot.rejected_draining) + "\n";
    out += "mmrpc_rpc_rejected_total{reason=\"overloaded\"} " +
           std::to_string(snapshot.rejected_overloaded) + "\n";
    out += "# HELP mmrpc_rpc_active_calls In-flight calls awaiting handler completion.\n";
    out += "# TYPE mmrpc_rpc_active_calls gauge\n";
    out += "mmrpc_rpc_active_calls " + std::to_string(snapshot.active_calls) + "\n";
    out += "# HELP mmrpc_rpc_connections Live TCP connections.\n";
    out += "# TYPE mmrpc_rpc_connections gauge\n";
    out += "mmrpc_rpc_connections " + std::to_string(snapshot.live_connections) + "\n";
    out += "# HELP mmrpc_rpc_draining 1 while the server is draining (GOAWAY sent).\n";
    out += "# TYPE mmrpc_rpc_draining gauge\n";
    out += "mmrpc_rpc_draining " + std::string(snapshot.draining ? "1" : "0") + "\n";
    out += "# HELP mmrpc_rpc_read_pauses Times connection reading was paused by output backpressure.\n";
    out += "# TYPE mmrpc_rpc_read_pauses counter\n";
    out += "mmrpc_rpc_read_pauses " + std::to_string(snapshot.read_pauses) + "\n";

    out += "# HELP mmrpc_rpc_method_calls_total RPC calls per service method.\n";
    out += "# TYPE mmrpc_rpc_method_calls_total counter\n";
    for (const auto& method : snapshot.methods) {
        out += "mmrpc_rpc_method_calls_total{service=\"" +
               escapeLabelValue(method.service) + "\",method=\"" +
               escapeLabelValue(method.method) + "\"} " + std::to_string(method.calls) +
               "\n";
    }
    out += "# HELP mmrpc_rpc_method_errors_total Non-OK RPC calls per service method.\n";
    out += "# TYPE mmrpc_rpc_method_errors_total counter\n";
    for (const auto& method : snapshot.methods) {
        out += "mmrpc_rpc_method_errors_total{service=\"" +
               escapeLabelValue(method.service) + "\",method=\"" +
               escapeLabelValue(method.method) + "\"} " + std::to_string(method.errors) +
               "\n";
    }
    out += "# HELP mmrpc_rpc_method_latency_seconds Handler latency per service method.\n";
    out += "# TYPE mmrpc_rpc_method_latency_seconds histogram\n";
    for (const auto& method : snapshot.methods) {
        const std::string labels = "service=\"" + escapeLabelValue(method.service) +
                                   "\",method=\"" + escapeLabelValue(method.method) +
                                   "\"";
        std::uint64_t cumulative = 0;
        const auto bucket_count = method.latency.bucket_counts.size();
        for (std::size_t index = 0; index < bucket_count; ++index) {
            cumulative += method.latency.bucket_counts[index];
            std::string upper_bound;
            if (index < method.latency.bucket_upper_bounds_us.size()) {
                upper_bound =
                    formatSeconds(method.latency.bucket_upper_bounds_us[index]);
            } else {
                upper_bound = "+Inf";
            }
            out += "mmrpc_rpc_method_latency_seconds_bucket{" + labels + ",le=\"" +
                   upper_bound + "\"} " + std::to_string(cumulative) + "\n";
        }
        out += "mmrpc_rpc_method_latency_seconds_sum{" + labels + "} " +
               formatSecondsFromMilliseconds(method.latency.sum_ms) + "\n";
        out += "mmrpc_rpc_method_latency_seconds_count{" + labels + "} " +
               std::to_string(method.latency.count) + "\n";
    }
    return out;
}

std::string RpcServer::statusJson(const ServerStats& snapshot) const {
    std::string json;
    json.reserve(1024U + snapshot.methods.size() * 160U);
    json += "{\"ready\":";
    json += snapshot.draining ? "false" : "true";
    json += ",\"draining\":";
    json += snapshot.draining ? "true" : "false";
    json += ",\"active_calls\":" + std::to_string(snapshot.active_calls);
    json += ",\"live_connections\":" + std::to_string(snapshot.live_connections);
    json += ",\"total_calls\":" + std::to_string(snapshot.total_calls);
    json += ",\"total_errors\":" + std::to_string(snapshot.total_errors);
    json += ",\"rejected_draining\":" + std::to_string(snapshot.rejected_draining);
    json += ",\"rejected_overloaded\":" + std::to_string(snapshot.rejected_overloaded);
    json += ",\"read_pauses\":" + std::to_string(snapshot.read_pauses);
    json += ",\"methods\":[";
    for (std::size_t index = 0; index < snapshot.methods.size(); ++index) {
        const auto& method = snapshot.methods[index];
        if (index > 0U) {
            json += ',';
        }
        json += "{\"service\":\"" + escapeLabelValue(method.service) + "\",\"method\":\"" +
                escapeLabelValue(method.method) + "\"";
        json += ",\"calls\":" + std::to_string(method.calls);
        json += ",\"errors\":" + std::to_string(method.errors);
        json += ",\"mean_ms\":" + formatMilliseconds(method.latency.meanMs());
        json += ",\"p99_ms\":" + formatMilliseconds(method.latency.quantileMs(0.99));
        json += '}';
    }
    json += "]}";
    return json;
}

HttpResponse RpcServer::handleAdminRequest(const HttpRequest& request) const {
    if (request.method != "GET") {
        return {405, "text/plain; charset=utf-8", "method not allowed; use GET\n"};
    }
    if (request.path == "/metrics") {
        return {200, "text/plain; version=0.0.4; charset=utf-8", metricsText()};
    }
    if (request.path == "/readyz") {
        if (draining_.load()) {
            return {503, "text/plain; charset=utf-8", "draining\n"};
        }
        return {200, "text/plain; charset=utf-8", "ready\n"};
    }
    if (request.path == "/status") {
        return {200, "application/json; charset=utf-8", statusJson(stats())};
    }
    return {404, "text/plain; charset=utf-8", "not found\n"};
}

void RpcServer::sendResponse(const net::TcpConnectionPtr& connection,
                             std::uint64_t request_id, base::Status status,
                             std::string payload,
                             std::uint64_t server_elapsed_us) {
    ResponseMeta response_metadata;
    response_metadata.status_code = status.code();
    response_metadata.error_message = status.message();
    response_metadata.server_elapsed_us = server_elapsed_us;

    auto encoded_metadata = MetadataCodec::encodeResponse(response_metadata);
    if (!encoded_metadata.ok()) {
        std::cerr << "Failed to encode response metadata: "
                  << encoded_metadata.status().toString() << '\n';
        connection->forceClose();
        return;
    }

    RpcFrame response;
    response.frame_type = FrameType::kResponse;
    response.request_id = request_id;
    response.metadata = std::move(encoded_metadata).value();
    response.payload = std::move(payload);

    auto encoded_frame = codec_.encode(response);
    if (!encoded_frame.ok()) {
        std::cerr << "Failed to encode RPC response frame: "
                  << encoded_frame.status().toString() << '\n';
        connection->forceClose();
        return;
    }
    connection->send(encoded_frame.value());
}

}  // namespace mmrpc::rpc
