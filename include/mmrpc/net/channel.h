#pragma once

#include <functional>
#include <memory>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/net/callbacks.h"

namespace mmrpc::net {

class EventLoop;

/**
 * @brief 描述一个 fd 关注哪些事件，以及事件发生后执行哪些回调。
 *
 * Channel 不拥有 fd，也不直接调用 read/write。它是 EventLoop 与具体连接对象之间的事件描述器。
 */
class Channel final : private base::NonCopyable {
  public:
    using EventCallback = std::function<void()>;
    using ReadEventCallback = std::function<void(Timestamp)>;

    Channel(EventLoop* loop, int fd);
    ~Channel();

    void handleEvent(Timestamp receive_time);
    void tie(const std::shared_ptr<void>& owner);

    void setReadCallback(ReadEventCallback callback) { read_callback_ = std::move(callback); }
    void setWriteCallback(EventCallback callback) { write_callback_ = std::move(callback); }
    void setCloseCallback(EventCallback callback) { close_callback_ = std::move(callback); }
    void setErrorCallback(EventCallback callback) { error_callback_ = std::move(callback); }

    [[nodiscard]] int fd() const noexcept { return fd_; }
    [[nodiscard]] int events() const noexcept { return events_; }
    void setReturnedEvents(int events) noexcept { returned_events_ = events; }
    [[nodiscard]] bool isNoneEvent() const noexcept { return events_ == kNoneEvent; }

    void enableReading();
    void disableReading();
    void enableWriting();
    void disableWriting();
    void disableAll();

    [[nodiscard]] bool isWriting() const noexcept { return (events_ & kWriteEvent) != 0; }
    [[nodiscard]] bool isReading() const noexcept { return (events_ & kReadEvent) != 0; }

    [[nodiscard]] int index() const noexcept { return index_; }
    void setIndex(int index) noexcept { index_ = index; }

    [[nodiscard]] EventLoop* ownerLoop() noexcept { return loop_; }
    void remove();

  private:
    void update();
    void handleEventWithGuard(Timestamp receive_time);

    static const int kNoneEvent;
    static const int kReadEvent;
    static const int kWriteEvent;

    EventLoop* loop_;
    const int fd_;
    int events_{0};
    int returned_events_{0};
    int index_{-1};
    bool tied_{false};
    bool event_handling_{false};
    std::weak_ptr<void> tie_;

    ReadEventCallback read_callback_;
    EventCallback write_callback_;
    EventCallback close_callback_;
    EventCallback error_callback_;
};

}  // namespace mmrpc::net
