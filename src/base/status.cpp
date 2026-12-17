#include "mmrpc/base/status.h"

#include <utility>

namespace mmrpc::base {

std::string_view statusCodeName(StatusCode code) noexcept {
    switch (code) {
        case StatusCode::kOk:
            return "OK";
        case StatusCode::kInvalidArgument:
            return "INVALID_ARGUMENT";
        case StatusCode::kNotFound:
            return "NOT_FOUND";
        case StatusCode::kResourceExhausted:
            return "RESOURCE_EXHAUSTED";
        case StatusCode::kDeadlineExceeded:
            return "DEADLINE_EXCEEDED";
        case StatusCode::kCancelled:
            return "CANCELLED";
        case StatusCode::kUnavailable:
            return "UNAVAILABLE";
        case StatusCode::kInternal:
            return "INTERNAL";
        case StatusCode::kUnimplemented:
            return "UNIMPLEMENTED";
        case StatusCode::kProtocolError:
            return "PROTOCOL_ERROR";
    }
    return "UNKNOWN";
}

Status::Status(StatusCode code, std::string message)
    : code_(code), message_(std::move(message)) {
    if (code_ == StatusCode::kOk && !message_.empty()) {
        message_.clear();
    }
}

std::string Status::toString() const {
    if (message_.empty()) {
        return std::string(statusCodeName(code_));
    }
    return std::string(statusCodeName(code_)) + ": " + message_;
}

}  // namespace mmrpc::base
