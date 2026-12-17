#pragma once

#include <condition_variable>
#include <coroutine>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>

namespace mmrpc::coroutine {

namespace detail {

struct CompletionState {
    std::mutex mutex;
    std::condition_variable condition;
    bool completed{false};
};

struct FinalAwaiter {
    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <typename Promise>
    std::coroutine_handle<> await_suspend(std::coroutine_handle<Promise> handle) const noexcept {
        auto& promise = handle.promise();
        const auto continuation = promise.continuation_;
        const auto completion = promise.completion_;
        {
            std::lock_guard lock(completion->mutex);
            completion->completed = true;
            completion->condition.notify_all();
        }
        // 发布 completed 后不再访问 promise。根等待线程即使随后销毁协程帧，
        // 本地 shared_ptr 仍会保证 CompletionState 存活到本函数返回。
        return continuation ? continuation : std::noop_coroutine();
    }

    void await_resume() const noexcept {}
};

}  // namespace detail

/**
 * @brief 一个惰性启动、单次等待的 C++20 协程任务。
 *
 * 重要规则：
 *   - 创建 Task 时协程不会立刻执行；第一次 co_await 或 get() 才启动。
 *   - Task 只能拥有一个等待者。
 *   - get() 是阻塞包装器，禁止在 EventLoop 线程中调用。
 */
template <typename T>
class [[nodiscard]] Task {
  public:
    struct promise_type;
    using Handle = std::coroutine_handle<promise_type>;

    struct promise_type {
        Task get_return_object() noexcept { return Task(Handle::from_promise(*this)); }
        std::suspend_always initial_suspend() const noexcept { return {}; }
        detail::FinalAwaiter final_suspend() const noexcept { return {}; }

        template <typename U>
        void return_value(U&& value) {
            value_.emplace(std::forward<U>(value));
        }

        void unhandled_exception() noexcept { exception_ = std::current_exception(); }

        std::optional<T> value_;
        std::exception_ptr exception_;
        std::coroutine_handle<> continuation_{};
        std::shared_ptr<detail::CompletionState> completion_{
            std::make_shared<detail::CompletionState>()};
        bool started_{false};
    };

    Task() = default;
    Task(Task&& other) noexcept : handle_(std::exchange(other.handle_, {})) {}
    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            reset();
            handle_ = std::exchange(other.handle_, {});
        }
        return *this;
    }

    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    ~Task() { reset(); }

    class Awaiter {
      public:
        explicit Awaiter(Handle handle) : handle_(handle) {}
        Awaiter(Awaiter&& other) noexcept : handle_(std::exchange(other.handle_, {})) {}
        Awaiter(const Awaiter&) = delete;
        Awaiter& operator=(const Awaiter&) = delete;
        ~Awaiter() {
            if (handle_) {
                handle_.destroy();
            }
        }

        [[nodiscard]] bool await_ready() const noexcept {
            return !handle_ || handle_.done();
        }

        std::coroutine_handle<> await_suspend(std::coroutine_handle<> continuation) {
            auto& promise = handle_.promise();
            if (promise.continuation_) {
                throw std::logic_error("Task can only be awaited once");
            }
            promise.continuation_ = continuation;
            promise.started_ = true;
            return handle_;
        }

        T await_resume() {
            if (!handle_) {
                throw std::logic_error("Attempted to await an empty Task");
            }
            auto handle = std::exchange(handle_, {});
            auto& promise = handle.promise();
            if (promise.exception_) {
                auto exception = promise.exception_;
                handle.destroy();
                std::rethrow_exception(exception);
            }
            if (!promise.value_.has_value()) {
                handle.destroy();
                throw std::logic_error("Task completed without a value");
            }
            T value = std::move(*promise.value_);
            handle.destroy();
            return value;
        }

      private:
        Handle handle_{};
    };

    [[nodiscard]] Awaiter operator co_await() && {
        return Awaiter(std::exchange(handle_, {}));
    }

    T get() {
        if (!handle_) {
            throw std::logic_error("Task::get called on an empty Task");
        }
        auto& promise = handle_.promise();
        if (promise.continuation_) {
            throw std::logic_error("Task already consumed by co_await cannot call get()");
        }
        if (!promise.started_) {
            promise.started_ = true;
            handle_.resume();
        }

        const auto completion = promise.completion_;
        {
            std::unique_lock lock(completion->mutex);
            completion->condition.wait(lock, [&completion] { return completion->completed; });
        }

        auto handle = std::exchange(handle_, {});
        if (promise.exception_) {
            auto exception = promise.exception_;
            handle.destroy();
            std::rethrow_exception(exception);
        }
        if (!promise.value_.has_value()) {
            handle.destroy();
            throw std::logic_error("Task completed without a value");
        }
        T value = std::move(*promise.value_);
        handle.destroy();
        return value;
    }

    [[nodiscard]] bool valid() const noexcept { return static_cast<bool>(handle_); }

  private:
    explicit Task(Handle handle) : handle_(handle) {}

    void reset() noexcept {
        if (handle_) {
            handle_.destroy();
            handle_ = {};
        }
    }

    Handle handle_{};
};

template <>
class [[nodiscard]] Task<void> {
  public:
    struct promise_type;
    using Handle = std::coroutine_handle<promise_type>;

    struct promise_type {
        Task get_return_object() noexcept { return Task(Handle::from_promise(*this)); }
        std::suspend_always initial_suspend() const noexcept { return {}; }
        detail::FinalAwaiter final_suspend() const noexcept { return {}; }
        void return_void() const noexcept {}
        void unhandled_exception() noexcept { exception_ = std::current_exception(); }

        std::exception_ptr exception_;
        std::coroutine_handle<> continuation_{};
        std::shared_ptr<detail::CompletionState> completion_{
            std::make_shared<detail::CompletionState>()};
        bool started_{false};
    };

    Task() = default;
    Task(Task&& other) noexcept : handle_(std::exchange(other.handle_, {})) {}
    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            reset();
            handle_ = std::exchange(other.handle_, {});
        }
        return *this;
    }
    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;
    ~Task() { reset(); }

    class Awaiter {
      public:
        explicit Awaiter(Handle handle) : handle_(handle) {}
        Awaiter(Awaiter&& other) noexcept : handle_(std::exchange(other.handle_, {})) {}
        Awaiter(const Awaiter&) = delete;
        Awaiter& operator=(const Awaiter&) = delete;
        ~Awaiter() {
            if (handle_) {
                handle_.destroy();
            }
        }

        [[nodiscard]] bool await_ready() const noexcept {
            return !handle_ || handle_.done();
        }

        std::coroutine_handle<> await_suspend(std::coroutine_handle<> continuation) {
            auto& promise = handle_.promise();
            if (promise.continuation_) {
                throw std::logic_error("Task can only be awaited once");
            }
            promise.continuation_ = continuation;
            promise.started_ = true;
            return handle_;
        }

        void await_resume() {
            if (!handle_) {
                throw std::logic_error("Attempted to await an empty Task");
            }
            auto handle = std::exchange(handle_, {});
            auto exception = handle.promise().exception_;
            handle.destroy();
            if (exception) {
                std::rethrow_exception(exception);
            }
        }

      private:
        Handle handle_{};
    };

    [[nodiscard]] Awaiter operator co_await() && {
        return Awaiter(std::exchange(handle_, {}));
    }

    void get() {
        if (!handle_) {
            throw std::logic_error("Task::get called on an empty Task");
        }
        auto& promise = handle_.promise();
        if (promise.continuation_) {
            throw std::logic_error("Task already consumed by co_await cannot call get()");
        }
        if (!promise.started_) {
            promise.started_ = true;
            handle_.resume();
        }
        const auto completion = promise.completion_;
        {
            std::unique_lock lock(completion->mutex);
            completion->condition.wait(lock, [&completion] { return completion->completed; });
        }
        auto handle = std::exchange(handle_, {});
        auto exception = handle.promise().exception_;
        handle.destroy();
        if (exception) {
            std::rethrow_exception(exception);
        }
    }

    [[nodiscard]] bool valid() const noexcept { return static_cast<bool>(handle_); }

  private:
    explicit Task(Handle handle) : handle_(handle) {}

    void reset() noexcept {
        if (handle_) {
            handle_.destroy();
            handle_ = {};
        }
    }

    Handle handle_{};
};

template <typename T>
T syncWait(Task<T> task) {
    return task.get();
}

inline void syncWait(Task<void> task) { task.get(); }

}  // namespace mmrpc::coroutine
