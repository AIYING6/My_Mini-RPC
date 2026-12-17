#pragma once

#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>

namespace mmrpc::net {

class Buffer;
class TcpConnection;

using TcpConnectionPtr = std::shared_ptr<TcpConnection>;
using Timestamp = std::chrono::steady_clock::time_point;
using TimerCallback = std::function<void()>;
using ConnectionCallback = std::function<void(const TcpConnectionPtr&)>;
using MessageCallback = std::function<void(const TcpConnectionPtr&, Buffer*, Timestamp)>;
using WriteCompleteCallback = std::function<void(const TcpConnectionPtr&)>;
using HighWaterMarkCallback = std::function<void(const TcpConnectionPtr&, std::size_t)>;
using CloseCallback = std::function<void(const TcpConnectionPtr&)>;

}  // namespace mmrpc::net
