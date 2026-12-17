#pragma once

#include <chrono>
#include <cmath>
#include <cstdint>
#include <functional>
#include <random>
#include <thread>

namespace mmrpc::base {

/**
 * @brief 为指数退避延迟叠加对称随机抖动（jitter），用于客户端重试和重连。
 *
 * 语义：
 *   result = base * (1 + U(-ratio, +ratio))，ratio 钳制在 [0, 1]。
 *   - 均值保持不变（无偏），但不同客户端/连接的退避时刻被打散，
 *     避免共享故障恢复后所有客户端在同一时刻重连/重试（惊群）。
 *   - ratio <= 0 时原样返回 base（测试可用 0 得到确定性延迟）。
 *   - base > 0 时返回值至少 1ms。
 *
 * 线程安全：每个线程有独立的 thread_local 随机数引擎，无共享状态。
 */
inline std::chrono::milliseconds applyJitter(std::chrono::milliseconds base, double ratio) {
    if (base <= std::chrono::milliseconds::zero()) {
        return std::chrono::milliseconds::zero();
    }
    if (!(ratio > 0.0)) {
        return base;
    }
    if (ratio > 1.0) {
        ratio = 1.0;
    }

    thread_local std::mt19937_64 generator([] {
        const auto time_seed = static_cast<std::uint64_t>(
            std::chrono::steady_clock::now().time_since_epoch().count());
        const auto thread_seed = static_cast<std::uint64_t>(
            std::hash<std::thread::id>{}(std::this_thread::get_id()));
        std::random_device device;
        return static_cast<std::uint64_t>(device()) ^ (time_seed << 1U) ^ thread_seed;
    }());
    std::uniform_real_distribution<double> distribution(-ratio, ratio);
    const double scaled =
        static_cast<double>(base.count()) * (1.0 + distribution(generator));
    auto jittered = static_cast<std::int64_t>(std::llround(scaled));
    if (jittered < 1) {
        jittered = 1;
    }
    return std::chrono::milliseconds(jittered);
}

}  // namespace mmrpc::base
