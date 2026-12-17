// LatencyHistogram 单元测试：固定桶计数、分位数上界估计、均值/极值与重置。

#include <chrono>
#include <cstdint>

#include "mmrpc/rpc/latency_histogram.h"
#include "mmrpc_test_assertions.h"

namespace {

using namespace std::chrono_literals;
using mmrpc::rpc::kLatencyHistogramFiniteBuckets;
using mmrpc::rpc::LatencyHistogram;
using mmrpc::rpc::LatencyHistogramSnapshot;

bool near(double actual, double expected) {
    const double diff = actual > expected ? actual - expected : expected - actual;
    return diff < 1e-6;
}

}  // namespace

MMRPC_TEST_CASE("empty histogram reports zero and keeps bucket shape") {
    LatencyHistogram histogram;
    const auto snapshot = histogram.snapshot();
    MMRPC_TEST_EXPECT_EQ(snapshot.count, static_cast<std::uint64_t>(0));
    MMRPC_TEST_EXPECT_EQ(snapshot.bucket_upper_bounds_us.size(),
                         kLatencyHistogramFiniteBuckets);
    MMRPC_TEST_EXPECT_EQ(snapshot.bucket_counts.size(),
                         kLatencyHistogramFiniteBuckets + 1U);
    MMRPC_TEST_EXPECT_EQ(snapshot.meanMs(), 0.0);
    MMRPC_TEST_EXPECT_EQ(snapshot.quantileMs(0.5), 0.0);
    MMRPC_TEST_EXPECT_EQ(snapshot.min_ms, 0.0);
    MMRPC_TEST_EXPECT_EQ(snapshot.max_ms, 0.0);
}

MMRPC_TEST_CASE("observations land in the expected buckets and track extremes") {
    LatencyHistogram histogram;
    histogram.observe(0ns);
    histogram.observe(500us);         // (250, 500] -> index 2
    histogram.observe(5ms);           // (2500, 5000] -> index 5
    histogram.observe(20ms);          // (10000, 25000] -> index 7
    histogram.observe(150ms);         // (100000, 250000] -> index 10
    histogram.observe(6s);            // > 5s -> +Inf index 15

    const auto snapshot = histogram.snapshot();
    MMRPC_TEST_EXPECT_EQ(snapshot.count, static_cast<std::uint64_t>(6));
    MMRPC_TEST_EXPECT_EQ(snapshot.bucket_counts[0], static_cast<std::uint64_t>(1));
    MMRPC_TEST_EXPECT_EQ(snapshot.bucket_counts[2], static_cast<std::uint64_t>(1));
    MMRPC_TEST_EXPECT_EQ(snapshot.bucket_counts[5], static_cast<std::uint64_t>(1));
    MMRPC_TEST_EXPECT_EQ(snapshot.bucket_counts[7], static_cast<std::uint64_t>(1));
    MMRPC_TEST_EXPECT_EQ(snapshot.bucket_counts[10], static_cast<std::uint64_t>(1));
    MMRPC_TEST_EXPECT_EQ(snapshot.bucket_counts[kLatencyHistogramFiniteBuckets],
                         static_cast<std::uint64_t>(1));
    std::uint64_t total = 0;
    for (const auto count : snapshot.bucket_counts) {
        total += count;
    }
    MMRPC_TEST_EXPECT_EQ(total, snapshot.count);

    MMRPC_TEST_EXPECT_EQ(snapshot.min_ms, 0.0);
    MMRPC_TEST_EXPECT_TRUE(near(snapshot.max_ms, 6000.0));
    MMRPC_TEST_EXPECT_TRUE(
        near(snapshot.meanMs(), (0.0 + 0.5 + 5.0 + 20.0 + 150.0 + 6000.0) / 6.0));
    MMRPC_TEST_EXPECT_EQ(snapshot.quantileMs(0.0), snapshot.min_ms);
    MMRPC_TEST_EXPECT_EQ(snapshot.quantileMs(1.0), snapshot.max_ms);
    // q=0.5 的目标累计数是 3，命中 5ms 所在 bucket 的上界 5ms。
    MMRPC_TEST_EXPECT_EQ(snapshot.quantileMs(0.5), 5.0);
    MMRPC_TEST_EXPECT_EQ(snapshot.quantileMs(0.99), snapshot.max_ms);
}

MMRPC_TEST_CASE("quantiles are monotonic upper bounds of the true quantile") {
    LatencyHistogram histogram;
    for (int i = 1; i <= 100; ++i) {
        histogram.observe(std::chrono::microseconds(static_cast<std::int64_t>(i) * 100));
    }
    const auto snapshot = histogram.snapshot();
    const double p50 = snapshot.quantileMs(0.50);
    const double p90 = snapshot.quantileMs(0.90);
    const double p99 = snapshot.quantileMs(0.99);
    MMRPC_TEST_EXPECT_TRUE(p50 <= p90);
    MMRPC_TEST_EXPECT_TRUE(p90 <= p99);
    // 真实 p50 约 5ms，分位数结果应落在 [真实值, 桶上界] 且不超过 10ms。
    MMRPC_TEST_EXPECT_TRUE(p50 >= 5.0);
    MMRPC_TEST_EXPECT_TRUE(p50 <= 10.0);
    MMRPC_TEST_EXPECT_TRUE(p99 >= 9.9);
    MMRPC_TEST_EXPECT_TRUE(p99 <= 10.0);
    MMRPC_TEST_EXPECT_TRUE(near(snapshot.max_ms, 10.0));
}

MMRPC_TEST_CASE("reset clears all counters") {
    LatencyHistogram histogram;
    histogram.observe(5ms);
    histogram.reset();
    const LatencyHistogramSnapshot snapshot = histogram.snapshot();
    MMRPC_TEST_EXPECT_EQ(snapshot.count, static_cast<std::uint64_t>(0));
    MMRPC_TEST_EXPECT_EQ(snapshot.meanMs(), 0.0);
    MMRPC_TEST_EXPECT_EQ(snapshot.quantileMs(0.5), 0.0);
    for (const auto count : snapshot.bucket_counts) {
        MMRPC_TEST_EXPECT_EQ(count, static_cast<std::uint64_t>(0));
    }
}

MMRPC_TEST_MAIN()
