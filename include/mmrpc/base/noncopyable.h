#pragma once

namespace mmrpc::base {

/**
 * @brief 禁止派生类发生复制。
 *
 * EventLoop、Socket、Channel 等对象与操作系统资源或线程绑定，不应被隐式复制。
 */
class NonCopyable {
  protected:
    NonCopyable() = default;
    ~NonCopyable() = default;

  public:
    NonCopyable(const NonCopyable&) = delete;
    NonCopyable& operator=(const NonCopyable&) = delete;
    NonCopyable(NonCopyable&&) = delete;
    NonCopyable& operator=(NonCopyable&&) = delete;
};

}  // namespace mmrpc::base
