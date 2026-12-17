#pragma once

#include <string>
#include <string_view>

namespace mmrpc::base {

/**
 * @brief 框架统一状态码。
 *
 * 客户端和服务端共享同一套错误语义，Status 的分类决定了调用是终结还是可重试。
 */
enum class StatusCode {
    kOk = 0,
    kInvalidArgument,
    kNotFound,
    kResourceExhausted,
    kDeadlineExceeded,
    kCancelled,
    kUnavailable,
    kInternal,
    kUnimplemented,
    kProtocolError,
};

std::string_view statusCodeName(StatusCode code) noexcept;

class Status {
  public:
    Status() noexcept = default;
    Status(StatusCode code, std::string message);

    [[nodiscard]] static Status okStatus() noexcept { return {}; }

    [[nodiscard]] bool ok() const noexcept { return code_ == StatusCode::kOk; }
    [[nodiscard]] StatusCode code() const noexcept { return code_; }
    [[nodiscard]] const std::string& message() const noexcept { return message_; }
    [[nodiscard]] std::string toString() const;

  private:
    StatusCode code_{StatusCode::kOk};
    std::string message_;
};

}  // namespace mmrpc::base
