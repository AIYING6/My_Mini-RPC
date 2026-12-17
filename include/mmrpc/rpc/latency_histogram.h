#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <vector>

namespace mmrpc::rpc {

/**
 * @brief 连接池调用延迟的固定桶直方图（Prometheus 风格），用于在内存中暴露
 *   p50/p90/p99 等分位数的近似快照，而无需保存每次调用的样本。
 *
 * 误差说明：
 *   bucket 边界是微秒级上界。quantileMs() 返回"累计计数首次达到 q*count 的
 *   bucket 的上界"，因此结果是真实分位数的上界估计（最坏误差为一个桶宽）。
 *   这适合做运维观测和回归对比，不适合当作精确审计数据。
 */

inline constexpr std::size_t kLatencyHistogramFiniteBuckets = 15;

// 微秒上界：100us .. 5s。最后一个隐式桶为 +Inf（由 max_ms 兜底）。
inline constexpr std::array<std::uint64_t, kLatencyHistogramFiniteBuckets>
    kDefaultLatencyBucketUpperBoundsUs{
        100ULL,    250ULL,     500ULL,      1000ULL,     2500ULL,
        5000ULL,   10000ULL,   25000ULL,    50000ULL,    100000ULL,
        250000ULL, 500000ULL,  1000000ULL,  2500000ULL,  5000000ULL};

struct LatencyHistogramSnapshot {
    // 有限桶上界（微秒），长度 kLatencyHistogramFiniteBuckets。
    std::vector<std::uint64_t> bucket_upper_bounds_us;
    // 长度比上界多 1：前 N 个是 (prev_bound, bound] 的计数，最后一个是 +Inf。
    std::vector<std::uint64_t> bucket_counts;
    std::uint64_t count{0};
    double sum_ms{0.0};
    double min_ms{0.0};
    double max_ms{0.0};

    [[nodiscard]] double meanMs() const noexcept {
        return count == 0U ? 0.0 : sum_ms / static_cast<double>(count);
    }

    // 近似 q 分位数（毫秒）。q<=0 返回 min_ms，q>=1 返回 max_ms；
    // 空快照返回 0。非空且 0<q<1 时返回命中的 bucket 上界（ms），
    // 落入 +Inf 桶时返回 max_ms。
    [[nodiscard]] double quantileMs(double q) const noexcept {
        if (count == 0U || bucket_counts.empty()) {
            return 0.0;
        }
        if (q <= 0.0) {
            return min_ms;
        }
        if (q >= 1.0) {
            return max_ms;
        }
        const double target = q * static_cast<double>(count);
        std::uint64_t cumulative = 0;
        for (std::size_t index = 0; index < bucket_counts.size(); ++index) {
            cumulative += bucket_counts[index];
            if (static_cast<double>(cumulative) >= target) {
                if (index < bucket_upper_bounds_us.size()) {
                    return static_cast<double>(bucket_upper_bounds_us[index]) / 1000.0;
                }
                return max_ms;
            }
        }
        return max_ms;
    }
};

class LatencyHistogram final {
  public:
    LatencyHistogram() = default;

    void observe(std::chrono::nanoseconds duration) {
        const auto raw_ns = duration.count();
        const auto clamped_ns = raw_ns > 0 ? raw_ns : 0;
        const auto microseconds =
            static_cast<std::uint64_t>(clamped_ns / 1000LL);
        const double milliseconds = static_cast<double>(clamped_ns) / 1'000'000.0;
        const std::size_t index = bucketIndex(microseconds);

        std::lock_guard lock(mutex_);
        ++buckets_[index];
        ++count_;
        sum_ms_ += milliseconds;
        if (count_ == 1U) {
            min_ms_ = milliseconds;
            max_ms_ = milliseconds;
        } else {
            min_ms_ = std::min(min_ms_, milliseconds);
            max_ms_ = std::max(max_ms_, milliseconds);
        }
    }

    [[nodiscard]] LatencyHistogramSnapshot snapshot() const {
        LatencyHistogramSnapshot result;
        result.bucket_upper_bounds_us.assign(
            kDefaultLatencyBucketUpperBoundsUs.begin(),
            kDefaultLatencyBucketUpperBoundsUs.end());
        std::lock_guard lock(mutex_);
        result.bucket_counts.assign(buckets_.begin(), buckets_.end());
        result.count = count_;
        result.sum_ms = sum_ms_;
        result.min_ms = min_ms_;
        result.max_ms = max_ms_;
        return result;
    }

    void reset() {
        std::lock_guard lock(mutex_);
        buckets_.fill(0);
        count_ = 0;
        sum_ms_ = 0.0;
        min_ms_ = 0.0;
        max_ms_ = 0.0;
    }

  private:
    static constexpr std::size_t kBucketSlots = kLatencyHistogramFiniteBuckets + 1U;

    static std::size_t bucketIndex(std::uint64_t microseconds) noexcept {
        for (std::size_t index = 0; index < kLatencyHistogramFiniteBuckets; ++index) {
            if (microseconds <= kDefaultLatencyBucketUpperBoundsUs[index]) {
                return index;
            }
        }
        return kLatencyHistogramFiniteBuckets;  // +Inf
    }

    mutable std::mutex mutex_;
    std::array<std::uint64_t, kBucketSlots> buckets_{};
    std::uint64_t count_{0};
    double sum_ms_{0.0};
    double min_ms_{0.0};
    double max_ms_{0.0};
};

}  // namespace mmrpc::rpc
