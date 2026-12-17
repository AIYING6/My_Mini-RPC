#pragma once

#include <atomic>
#include <memory>
#include <string>
#include <string_view>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/net/buffer.h"
#include "mmrpc/net/callbacks.h"
#include "mmrpc/net/inet_address.h"

namespace mmrpc::net {

class Channel;
class EventLoop;
class Socket;

/**
 * @brief 管理单个 TCP 连接的读取、发送、关闭和生命周期。
 *
 *   TCP、非阻塞 IO、Reactor、Buffer、shared_ptr、线程封闭、背压。
 *
 * 线程要求：
 *   连接状态只能在所属 EventLoop 线程中真正修改；跨线程 send 会投递回所属线程。
 */
class TcpConnection final : private base::NonCopyable,
                            public std::enable_shared_from_this<TcpConnection> {
  public:
    TcpConnection(EventLoop* loop, std::string name, int socket_fd,
                  const InetAddress& local_address, const InetAddress& peer_address);
    ~TcpConnection();

    [[nodiscard]] EventLoop* loop() const noexcept { return loop_; }
    [[nodiscard]] const std::string& name() const noexcept { return name_; }
    [[nodiscard]] const InetAddress& localAddress() const noexcept { return local_address_; }
    [[nodiscard]] const InetAddress& peerAddress() const noexcept { return peer_address_; }
    [[nodiscard]] bool connected() const noexcept { return state_.load() == State::kConnected; }
    [[nodiscard]] bool disconnected() const noexcept {
        return state_.load() == State::kDisconnected;
    }

    void send(std::string_view message);
    void shutdown();
    void forceClose();
    // 背压控制（只能在所属 EventLoop 线程调用）：
    //   pauseReading() 从 epoll 移除可读事件，停止从对端读取新数据；
    //   resumeReading() 重新关注可读事件。pauseReading() 之后，一旦输出缓冲
    //   完全写空，TcpConnection 会自动恢复读取（无需调用方监听写完成）。
    void pauseReading();
    void resumeReading();
    [[nodiscard]] bool reading() const noexcept { return reading_; }
    // 连接建立时默认开启 TCP_NODELAY（见 connectEstablished 注释）。
    // 此接口仅供调用方按需关闭；在 connectEstablished 之前调用无效。
    void setTcpNoDelay(bool enabled);

    void setConnectionCallback(ConnectionCallback callback) {
        connection_callback_ = std::move(callback);
    }
    void setMessageCallback(MessageCallback callback) { message_callback_ = std::move(callback); }
    void setWriteCompleteCallback(WriteCompleteCallback callback) {
        write_complete_callback_ = std::move(callback);
    }
    void setHighWaterMarkCallback(HighWaterMarkCallback callback, std::size_t high_water_mark) {
        high_water_mark_callback_ = std::move(callback);
        high_water_mark_ = high_water_mark;
    }
    void setCloseCallback(CloseCallback callback) { close_callback_ = std::move(callback); }

    template <typename T>
    void setContext(std::shared_ptr<T> context) {
        context_ = std::move(context);
    }

    template <typename T>
    [[nodiscard]] std::shared_ptr<T> context() const {
        return std::static_pointer_cast<T>(context_);
    }

    void clearContext() { context_.reset(); }

    [[nodiscard]] Buffer* inputBuffer() noexcept { return &input_buffer_; }
    [[nodiscard]] Buffer* outputBuffer() noexcept { return &output_buffer_; }

    void connectEstablished();
    void connectDestroyed();

  private:
    enum class State { kDisconnected, kConnecting, kConnected, kDisconnecting };

    void setState(State state) noexcept { state_.store(state); }
    void handleRead(Timestamp receive_time);
    void handleWrite();
    void handleClose();
    void handleError();
    void sendInLoop(std::string_view message);
    void shutdownInLoop();
    void forceCloseInLoop();

    EventLoop* loop_;
    const std::string name_;
    std::atomic<State> state_{State::kConnecting};
    bool reading_{true};
    bool backpressure_paused_{false};
    std::unique_ptr<Socket> socket_;
    std::unique_ptr<Channel> channel_;
    const InetAddress local_address_;
    const InetAddress peer_address_;

    ConnectionCallback connection_callback_;
    MessageCallback message_callback_;
    WriteCompleteCallback write_complete_callback_;
    HighWaterMarkCallback high_water_mark_callback_;
    CloseCallback close_callback_;
    std::size_t high_water_mark_{64U * 1024U * 1024U};
    std::shared_ptr<void> context_;

    Buffer input_buffer_;
    Buffer output_buffer_;
};

}  // namespace mmrpc::net
