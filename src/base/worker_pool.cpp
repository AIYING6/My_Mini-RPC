#include "mmrpc/base/worker_pool.h"

#include <exception>
#include <iostream>
#include <utility>

namespace mmrpc::base {

WorkerPool::WorkerPool(std::size_t thread_count, std::size_t queue_capacity, std::string name)
    : thread_count_(thread_count),
      queue_capacity_(queue_capacity),
      name_(std::move(name)) {}

WorkerPool::~WorkerPool() { stop(); }

Status WorkerPool::start() {
    std::unique_lock lock(mutex_);
    if (started_) {
        return Status::okStatus();
    }
    if (thread_count_ == 0U) {
        return {StatusCode::kInvalidArgument, "WorkerPool thread_count must be positive"};
    }
    if (queue_capacity_ == 0U) {
        return {StatusCode::kInvalidArgument, "WorkerPool queue_capacity must be positive"};
    }

    stopping_ = false;
    started_ = true;
    try {
        threads_.reserve(thread_count_);
        for (std::size_t index = 0; index < thread_count_; ++index) {
            threads_.emplace_back([this, index] { workerLoop(index); });
        }
    } catch (const std::exception& error) {
        stopping_ = true;
        condition_.notify_all();
        lock.unlock();
        for (auto& thread : threads_) {
            if (thread.joinable()) {
                thread.join();
            }
        }
        lock.lock();
        threads_.clear();
        started_ = false;
        stopping_ = false;
        return {StatusCode::kInternal,
                "Failed to create worker thread: " + std::string(error.what())};
    } catch (...) {
        stopping_ = true;
        condition_.notify_all();
        lock.unlock();
        for (auto& thread : threads_) {
            if (thread.joinable()) {
                thread.join();
            }
        }
        lock.lock();
        threads_.clear();
        started_ = false;
        stopping_ = false;
        return {StatusCode::kInternal, "Unknown error while creating worker thread"};
    }
    return Status::okStatus();
}

Status WorkerPool::submit(Task task) {
    if (!task) {
        return {StatusCode::kInvalidArgument, "WorkerPool task must not be empty"};
    }

    {
        std::lock_guard lock(mutex_);
        if (!started_ || stopping_) {
            return {StatusCode::kUnavailable, "WorkerPool is not started or is stopping"};
        }
        if (tasks_.size() >= queue_capacity_) {
            return {StatusCode::kResourceExhausted, "WorkerPool bounded queue is full"};
        }
        tasks_.push_back(std::move(task));
    }
    condition_.notify_one();
    return Status::okStatus();
}

void WorkerPool::stop() {
    {
        std::lock_guard lock(mutex_);
        if (!started_) {
            return;
        }
        stopping_ = true;
    }
    condition_.notify_all();

    for (auto& thread : threads_) {
        if (thread.joinable()) {
            thread.join();
        }
    }

    {
        std::lock_guard lock(mutex_);
        threads_.clear();
        tasks_.clear();
        started_ = false;
        stopping_ = false;
    }
}

bool WorkerPool::running() const {
    std::lock_guard lock(mutex_);
    return started_ && !stopping_;
}

std::size_t WorkerPool::queueSize() const {
    std::lock_guard lock(mutex_);
    return tasks_.size();
}

void WorkerPool::workerLoop(std::size_t worker_index) {
    (void)worker_index;
    while (true) {
        Task task;
        {
            std::unique_lock lock(mutex_);
            condition_.wait(lock, [this] { return stopping_ || !tasks_.empty(); });
            if (stopping_ && tasks_.empty()) {
                return;
            }
            task = std::move(tasks_.front());
            tasks_.pop_front();
        }

        try {
            task();
        } catch (const std::exception& error) {
            std::cerr << "WorkerPool " << name_ << " task threw exception: " << error.what() << '\n';
        } catch (...) {
            std::cerr << "WorkerPool " << name_ << " task threw an unknown exception\n";
        }
    }
}

}  // namespace mmrpc::base
