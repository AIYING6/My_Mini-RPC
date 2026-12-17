#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/base/status.h"

namespace mmrpc::base {

/**
 * @brief 提供固定线程数、有界任务队列的 Worker Pool。
 *
 * 设计边界：
 *   - EventLoop 只处理短时网络与状态操作；阻塞或 CPU 任务提交到这里。
 *   - 队列满时返回 RESOURCE_EXHAUSTED，禁止无限积压。
 *   - stop() 会停止接收新任务，并等待已接收任务执行完成。
 */
class WorkerPool final : private NonCopyable {
  public:
    using Task = std::function<void()>;

    WorkerPool(std::size_t thread_count, std::size_t queue_capacity,
               std::string name = "mmrpc-worker");
    ~WorkerPool();

    [[nodiscard]] Status start();
    [[nodiscard]] Status submit(Task task);
    void stop();

    [[nodiscard]] bool running() const;
    [[nodiscard]] std::size_t threadCount() const noexcept { return thread_count_; }
    [[nodiscard]] std::size_t queueCapacity() const noexcept { return queue_capacity_; }
    [[nodiscard]] std::size_t queueSize() const;

  private:
    void workerLoop(std::size_t worker_index);

    const std::size_t thread_count_;
    const std::size_t queue_capacity_;
    const std::string name_;

    mutable std::mutex mutex_;
    std::condition_variable condition_;
    std::deque<Task> tasks_;
    std::vector<std::thread> threads_;
    bool started_{false};
    bool stopping_{false};
};

}  // namespace mmrpc::base
