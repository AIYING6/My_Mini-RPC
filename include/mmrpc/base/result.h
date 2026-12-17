#pragma once

#include <stdexcept>
#include <utility>
#include <variant>

#include "mmrpc/base/status.h"

namespace mmrpc::base {

/**
 * @brief 保存“成功值”或“错误状态”。
 *
 * 预期内错误使用 Result 返回，避免用异常表示普通网络失败、参数错误或超时。
 */
template <typename T>
class Result {
  public:
    Result(T value) : storage_(std::move(value)) {}
    Result(Status status) : storage_(std::move(status)) {
        if (std::get<Status>(storage_).ok()) {
            throw std::invalid_argument("Result error branch cannot contain an OK Status");
        }
    }

    [[nodiscard]] bool ok() const noexcept { return std::holds_alternative<T>(storage_); }

    [[nodiscard]] const T& value() const& {
        ensureOk();
        return std::get<T>(storage_);
    }

    [[nodiscard]] T& value() & {
        ensureOk();
        return std::get<T>(storage_);
    }

    [[nodiscard]] T&& value() && {
        ensureOk();
        return std::move(std::get<T>(storage_));
    }

    [[nodiscard]] const Status& status() const& {
        if (ok()) {
            static const Status kOkStatus;
            return kOkStatus;
        }
        return std::get<Status>(storage_);
    }

  private:
    void ensureOk() const {
        if (!ok()) {
            throw std::logic_error("Accessed value() on failed Result: " + status().toString());
        }
    }

    std::variant<T, Status> storage_;
};

}  // namespace mmrpc::base
