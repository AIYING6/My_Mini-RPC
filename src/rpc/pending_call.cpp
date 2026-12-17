#include "mmrpc/rpc/pending_call.h"

#include <iostream>
#include <stdexcept>
#include <utility>

namespace mmrpc::rpc {

bool PendingCall::tryComplete(base::Result<RpcResponse> result) {
    RpcCallback callback;
    base::Result<RpcResponse> callback_result = result;
    {
        std::lock_guard lock(mutex_);
        if (result_.has_value()) {
            return false;
        }
        result_.emplace(std::move(result));
        callback = std::move(callback_);
    }
    condition_.notify_all();
    if (callback) {
        try {
            callback(std::move(callback_result));
        } catch (const std::exception& error) {
            std::cerr << "RPC completion callback threw exception: " << error.what() << '\n';
        } catch (...) {
            std::cerr << "RPC completion callback threw an unknown exception\n";
        }
    }
    return true;
}

void PendingCall::wait() {
    std::unique_lock lock(mutex_);
    condition_.wait(lock, [this] { return result_.has_value(); });
}

bool PendingCall::waitUntil(std::chrono::steady_clock::time_point deadline) {
    std::unique_lock lock(mutex_);
    return condition_.wait_until(lock, deadline, [this] { return result_.has_value(); });
}

base::Result<RpcResponse> PendingCall::result() const {
    std::lock_guard lock(mutex_);
    if (!result_.has_value()) {
        throw std::logic_error("PendingCall has not completed");
    }
    return *result_;
}

bool PendingCall::completed() const {
    std::lock_guard lock(mutex_);
    return result_.has_value();
}

void PendingCall::setTimerId(net::TimerId timer_id) {
    std::lock_guard lock(mutex_);
    timer_id_ = timer_id;
}

net::TimerId PendingCall::takeTimerId() {
    std::lock_guard lock(mutex_);
    const auto timer_id = timer_id_;
    timer_id_ = net::TimerId{};
    return timer_id;
}

base::Status PendingCallTable::insert(const std::shared_ptr<PendingCall>& call) {
    if (!call) {
        return {base::StatusCode::kInvalidArgument, "PendingCall must not be empty"};
    }
    std::lock_guard lock(mutex_);
    if (calls_.contains(call->requestId())) {
        return {base::StatusCode::kInternal,
                "Duplicate request_id: " + std::to_string(call->requestId())};
    }
    calls_.emplace(call->requestId(), call);
    return base::Status::okStatus();
}

std::shared_ptr<PendingCall> PendingCallTable::find(std::uint64_t request_id) const {
    std::lock_guard lock(mutex_);
    const auto iterator = calls_.find(request_id);
    return iterator == calls_.end() ? std::shared_ptr<PendingCall>{} : iterator->second;
}

std::shared_ptr<PendingCall> PendingCallTable::take(std::uint64_t request_id) {
    std::lock_guard lock(mutex_);
    const auto iterator = calls_.find(request_id);
    if (iterator == calls_.end()) {
        return {};
    }
    auto call = iterator->second;
    calls_.erase(iterator);
    return call;
}

bool PendingCallTable::eraseIfSame(std::uint64_t request_id,
                                   const std::shared_ptr<PendingCall>& expected) {
    std::lock_guard lock(mutex_);
    const auto iterator = calls_.find(request_id);
    if (iterator == calls_.end() || iterator->second != expected) {
        return false;
    }
    calls_.erase(iterator);
    return true;
}

std::vector<std::shared_ptr<PendingCall>> PendingCallTable::takeAll() {
    std::vector<std::shared_ptr<PendingCall>> calls;
    {
        std::lock_guard lock(mutex_);
        calls.reserve(calls_.size());
        for (auto& [request_id, call] : calls_) {
            (void)request_id;
            calls.push_back(std::move(call));
        }
        calls_.clear();
    }
    return calls;
}

void PendingCallTable::failAll(const base::Status& status) {
    for (const auto& call : takeAll()) {
        (void)call->tryComplete(status);
    }
}

std::size_t PendingCallTable::size() const {
    std::lock_guard lock(mutex_);
    return calls_.size();
}

}  // namespace mmrpc::rpc
