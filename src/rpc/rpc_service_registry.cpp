#include "mmrpc/rpc/rpc_service_registry.h"

#include <exception>
#include <mutex>
#include <utility>

namespace mmrpc::rpc {

base::Status RpcServiceRegistry::registerMethod(std::string service, std::string method,
                                                MethodHandler handler) {
    if (service.empty() || method.empty()) {
        return {base::StatusCode::kInvalidArgument, "service and method must not be empty"};
    }
    if (!handler) {
        return {base::StatusCode::kInvalidArgument, "handler must not be empty"};
    }

    const std::string key = makeKey(service, method);
    std::unique_lock lock(mutex_);
    if (handlers_.contains(key)) {
        return {base::StatusCode::kInvalidArgument,
                "RPC method already registered: " + service + "." + method};
    }
    handlers_.emplace(key, std::move(handler));
    return base::Status::okStatus();
}

base::Result<std::string> RpcServiceRegistry::invoke(
    std::string_view service, std::string_view method, std::string_view payload,
    const RpcRequestContext& context) const {
    MethodHandler handler;
    {
        std::shared_lock lock(mutex_);
        const auto iterator = handlers_.find(makeKey(service, method));
        if (iterator == handlers_.end()) {
            return base::Status(base::StatusCode::kNotFound,
                                "RPC method not found: " + std::string(service) + "." +
                                    std::string(method));
        }
        handler = iterator->second;
    }

    try {
        return handler(payload, context);
    } catch (const std::exception& error) {
        return base::Status(base::StatusCode::kInternal,
                            "RPC handler threw exception: " + std::string(error.what()));
    } catch (...) {
        return base::Status(base::StatusCode::kInternal, "RPC handler threw an unknown exception");
    }
}

bool RpcServiceRegistry::contains(std::string_view service, std::string_view method) const {
    std::shared_lock lock(mutex_);
    return handlers_.contains(makeKey(service, method));
}

std::size_t RpcServiceRegistry::methodCount() const {
    std::shared_lock lock(mutex_);
    return handlers_.size();
}

std::string RpcServiceRegistry::makeKey(std::string_view service, std::string_view method) {
    std::string key;
    key.reserve(service.size() + method.size() + 1U);
    key.append(service);
    key.push_back('\0');
    key.append(method);
    return key;
}

}  // namespace mmrpc::rpc
