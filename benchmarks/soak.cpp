// My_Mini_RPC long-running soak.
//
// Question this answers:
//   After hours of continuous calls with repeated transport-failure injection,
//   does the client retry/pool path keep recovering every call while process
//   resources (RSS, open FDs) and server-side call state stay flat?
//
// Method
// ------
// * One RpcServer (IO EventLoop pool + worker pool, 1 KiB max payload) with
//   Soak/Echo (echo) and Soak/MaybeKick (returns a 4 KiB payload every
//   --kick-every calls, which fails response encoding and makes the server
//   forceClose the connection -- a deterministic transport failure without
//   test-only hooks).
// * One shared RpcConnectionPool owned by a dedicated EventLoopThread.
//   Caller threads run synchronous pool->call() with idempotent=true and the
//   pool-level retry options, so every injected connection kill must be
//   recovered by RpcChannel retry. Retry throttling is enabled with a wide
//   bucket (max_tokens=100, token_ratio=0.05) which must never trip at the
//   default 1/200 failure rate.
// * The driver samples /proc/self RSS and /proc/self/fd every
//   --sample-interval-seconds, together with pool/server counters, and prints
//   `MMRPC_SOAK_SAMPLE {...}` lines. A baseline sample is taken after
//   --warmup-seconds; growth is measured against that baseline (not process
//   start) so one-time startup allocations are not reported as a leak.
// * Output: `MMRPC_SOAK_DONE {...}` with all final counters and `pass`. Exit
//   code is non-zero when any call failed, no kick was injected, server-side
//   active calls were left behind, or RSS/FD growth exceeded the configured
//   limits.
//
// Usage:
//   mmrpc_soak [--duration-seconds 1800] [--sample-interval-seconds 30]
//               [--warmup-seconds 30] [--port 0]
//               [--client-threads 4] [--payload 64]
//               [--io-threads 2] [--worker-threads 4]
//               [--min-connections 1] [--max-connections 4]
//               [--max-inflight 16] [--max-waiting 256]
//               [--timeout-ms 5000] [--kick-every 200]
//               [--max-attempts 10] [--retry-initial-delay-ms 10]
//               [--retry-max-delay-ms 100] [--reconnect-delay-ms 10]
//               [--max-slot-failures 1000]
//               [--max-rss-growth-mb 16] [--max-fd-growth 8]
//
// --port 0 probes for a free TCP port in 19800-19899.

#include <dirent.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "mmrpc/base/result.h"
#include "mmrpc/base/status.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/event_loop_thread.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/rpc/connection_pool.h"
#include "mmrpc/rpc/endpoint.h"
#include "mmrpc/rpc/retry_throttler.h"
#include "mmrpc/rpc/rpc_server.h"

namespace {

using namespace std::chrono_literals;
using mmrpc::base::Result;
using mmrpc::base::Status;
using mmrpc::rpc::Endpoint;
using mmrpc::rpc::RpcCallOptions;
using mmrpc::rpc::RpcConnectionPool;
using mmrpc::rpc::RpcRequestContext;
using mmrpc::rpc::RpcRetryOptions;
using mmrpc::rpc::RpcServer;

struct Options {
    std::int64_t duration_seconds{1800};
    std::int64_t sample_interval_seconds{30};
    std::int64_t warmup_seconds{30};
    std::uint16_t port{0};
    int client_threads{4};
    std::size_t payload{64};
    int io_threads{2};
    int worker_threads{4};
    std::size_t min_connections{1};
    std::size_t max_connections{4};
    std::size_t max_inflight{16};
    std::size_t max_waiting{256};
    std::int64_t timeout_ms{5000};
    std::int64_t kick_every{200};
    std::size_t max_attempts{10};
    std::int64_t retry_initial_delay_ms{10};
    std::int64_t retry_max_delay_ms{100};
    std::int64_t reconnect_delay_ms{10};
    std::size_t max_slot_failures{1000};
    std::int64_t max_rss_growth_mb{16};
    int max_fd_growth{8};
};

[[noreturn]] void usageError(const std::string& message) {
    std::cerr << "error: " << message << '\n';
    std::exit(2);
}

Options parseOptions(int argc, char* argv[]) {
    Options options;
    for (int i = 1; i < argc; ++i) {
        const std::string flag = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc) {
                usageError("missing value for " + flag);
            }
            return argv[++i];
        };
        try {
            if (flag == "--duration-seconds") {
                options.duration_seconds = std::stoll(next());
            } else if (flag == "--sample-interval-seconds") {
                options.sample_interval_seconds = std::stoll(next());
            } else if (flag == "--warmup-seconds") {
                options.warmup_seconds = std::stoll(next());
            } else if (flag == "--port") {
                options.port = static_cast<std::uint16_t>(std::stoi(next()));
            } else if (flag == "--client-threads") {
                options.client_threads = std::stoi(next());
            } else if (flag == "--payload") {
                options.payload = static_cast<std::size_t>(std::stoul(next()));
            } else if (flag == "--io-threads") {
                options.io_threads = std::stoi(next());
            } else if (flag == "--worker-threads") {
                options.worker_threads = std::stoi(next());
            } else if (flag == "--min-connections") {
                options.min_connections = static_cast<std::size_t>(std::stoul(next()));
            } else if (flag == "--max-connections") {
                options.max_connections = static_cast<std::size_t>(std::stoul(next()));
            } else if (flag == "--max-inflight") {
                options.max_inflight = static_cast<std::size_t>(std::stoul(next()));
            } else if (flag == "--max-waiting") {
                options.max_waiting = static_cast<std::size_t>(std::stoul(next()));
            } else if (flag == "--timeout-ms") {
                options.timeout_ms = std::stoll(next());
            } else if (flag == "--kick-every") {
                options.kick_every = std::stoll(next());
            } else if (flag == "--max-attempts") {
                options.max_attempts = static_cast<std::size_t>(std::stoul(next()));
            } else if (flag == "--retry-initial-delay-ms") {
                options.retry_initial_delay_ms = std::stoll(next());
            } else if (flag == "--retry-max-delay-ms") {
                options.retry_max_delay_ms = std::stoll(next());
            } else if (flag == "--reconnect-delay-ms") {
                options.reconnect_delay_ms = std::stoll(next());
            } else if (flag == "--max-slot-failures") {
                options.max_slot_failures = static_cast<std::size_t>(std::stoul(next()));
            } else if (flag == "--max-rss-growth-mb") {
                options.max_rss_growth_mb = std::stoll(next());
            } else if (flag == "--max-fd-growth") {
                options.max_fd_growth = std::stoi(next());
            } else {
                usageError("unknown flag " + flag);
            }
        } catch (const std::exception&) {
            usageError("invalid numeric value for " + flag);
        }
    }
    if (options.duration_seconds <= 0 || options.sample_interval_seconds <= 0) {
        usageError("--duration-seconds and --sample-interval-seconds must be positive");
    }
    if (options.warmup_seconds < 0 || options.warmup_seconds >= options.duration_seconds) {
        usageError("--warmup-seconds must be in [0, duration-seconds)");
    }
    if (options.io_threads < 0 || options.io_threads > 64) {
        usageError("--io-threads must be in [0, 64]");
    }
    if (options.client_threads <= 0 || options.payload == 0 ||
        options.worker_threads <= 0 || options.timeout_ms <= 0) {
        usageError("client-threads/payload/worker-threads/timeout-ms must be positive");
    }
    if (options.min_connections == 0 || options.max_connections < options.min_connections ||
        options.max_inflight == 0 || options.max_waiting == 0 ||
        options.max_slot_failures == 0 || options.max_attempts == 0) {
        usageError("invalid pool/retry size configuration");
    }
    if (options.retry_initial_delay_ms <= 0 ||
        options.retry_max_delay_ms < options.retry_initial_delay_ms ||
        options.reconnect_delay_ms <= 0 || options.kick_every < 0) {
        usageError("invalid retry/reconnect delay or kick configuration");
    }
    if (options.max_rss_growth_mb < 0 || options.max_fd_growth < 0) {
        usageError("--max-rss-growth-mb and --max-fd-growth must be non-negative");
    }
    return options;
}

bool portAvailable(std::uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return false;
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(port);
    const int bound = ::bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address));
    ::close(fd);
    return bound == 0;
}

std::uint16_t pickPort(std::uint16_t requested) {
    if (requested != 0) {
        return requested;
    }
    for (std::uint16_t candidate = 19800; candidate < 19900; ++candidate) {
        if (portAvailable(candidate)) {
            return candidate;
        }
    }
    usageError("no free port in 19800-19899");
}

std::int64_t readRssKb() {
    std::ifstream status("/proc/self/status");
    std::string line;
    while (std::getline(status, line)) {
        if (line.rfind("VmRSS:", 0) == 0) {
            std::istringstream stream(line);
            std::string key;
            std::int64_t value = 0;
            stream >> key >> value;
            return value;
        }
    }
    return 0;
}

int countOpenFds() {
    DIR* dir = ::opendir("/proc/self/fd");
    if (dir == nullptr) {
        return -1;
    }
    int count = 0;
    for (;;) {
        const dirent* entry = ::readdir(dir);
        if (entry == nullptr) {
            break;
        }
        const std::string_view name(entry->d_name);
        if (name == "." || name == "..") {
            continue;
        }
        ++count;
    }
    ::closedir(dir);
    return count;
}

struct SoakSample {
    double elapsed_s{0.0};
    std::int64_t ok{0};
    std::int64_t failed{0};
    std::int64_t kicks{0};
    std::int64_t rss_kb{0};
    int fds{-1};
    std::size_t connections{0};
    std::size_t connected{0};
    std::size_t evicted_slots{0};
    std::size_t retry_attempts{0};
    std::size_t retry_successes{0};
    std::size_t retry_throttled{0};
    std::size_t server_total_calls{0};
    std::size_t server_total_errors{0};
    std::size_t server_active_calls{0};
};

void printSample(const SoakSample& sample) {
    std::cout << "MMRPC_SOAK_SAMPLE {\"elapsed_s\": " << std::fixed << std::setprecision(1)
              << sample.elapsed_s << ", \"ok\": " << sample.ok
              << ", \"failed\": " << sample.failed << ", \"kicks\": " << sample.kicks
              << ", \"rss_kb\": " << sample.rss_kb << ", \"fds\": " << sample.fds
              << ", \"connections\": " << sample.connections
              << ", \"connected\": " << sample.connected
              << ", \"evicted_slots\": " << sample.evicted_slots
              << ", \"retry_attempts\": " << sample.retry_attempts
              << ", \"retry_successes\": " << sample.retry_successes
              << ", \"retry_throttled\": " << sample.retry_throttled
              << ", \"server_total_calls\": " << sample.server_total_calls
              << ", \"server_total_errors\": " << sample.server_total_errors
              << ", \"server_active_calls\": " << sample.server_active_calls << "}\n";
    std::cout.flush();
}

SoakSample collectSample(std::chrono::steady_clock::time_point started,
                         const std::atomic<std::int64_t>& ok,
                         const std::atomic<std::int64_t>& failed,
                         std::int64_t kicks_baseline,
                         const std::shared_ptr<std::atomic<std::int64_t>>& kick_events,
                         const std::shared_ptr<RpcConnectionPool>& pool,
                         const RpcServer* server) {
    SoakSample sample;
    sample.elapsed_s =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();
    sample.ok = ok.load(std::memory_order_relaxed);
    sample.failed = failed.load(std::memory_order_relaxed);
    sample.kicks = kick_events->load() - kicks_baseline;
    sample.rss_kb = readRssKb();
    sample.fds = countOpenFds();
    const auto pool_stats = pool->stats();
    sample.connections = pool_stats.connection_count;
    sample.connected = pool_stats.connected_count;
    sample.evicted_slots = pool_stats.evicted_slots;
    sample.retry_attempts = pool_stats.retry_attempts;
    sample.retry_successes = pool_stats.retry_successes;
    sample.retry_throttled = pool_stats.retry_throttled;
    const auto server_stats = server->stats();
    sample.server_total_calls = server_stats.total_calls;
    sample.server_total_errors = server_stats.total_errors;
    sample.server_active_calls = server_stats.active_calls;
    return sample;
}

}  // namespace

int main(int argc, char* argv[]) {
    const Options options = parseOptions(argc, argv);
    const std::uint16_t port = pickPort(options.port);
    const std::string method = options.kick_every > 0 ? "MaybeKick" : "Echo";

    std::cerr << "[soak] duration=" << options.duration_seconds
              << "s sample_interval=" << options.sample_interval_seconds
              << "s warmup=" << options.warmup_seconds << "s port=" << port
              << " client_threads=" << options.client_threads
              << " payload=" << options.payload << "B"
              << " kick_every=" << options.kick_every
              << " max_attempts=" << options.max_attempts
              << " rss_limit_mb=" << options.max_rss_growth_mb
              << " fd_limit=" << options.max_fd_growth << '\n';

    // Server lifecycle: created/started/destroyed inside its base loop thread.
    mmrpc::net::EventLoopThread server_base_thread({}, "soak-server-base");
    auto* server_base_loop = server_base_thread.startLoop();

    auto kick_counter = std::make_shared<std::atomic<std::int64_t>>(0);
    auto kick_events = std::make_shared<std::atomic<std::int64_t>>(0);

    std::unique_ptr<RpcServer> server;
    mmrpc::base::Status server_status;
    {
        std::mutex init_mutex;
        std::condition_variable init_cv;
        bool initialized = false;
        server_base_loop->runInLoop([&] {
            mmrpc::rpc::CodecLimits limits;
            limits.max_payload_length = 1024U;
            server = std::make_unique<RpcServer>(server_base_loop,
                                                 mmrpc::net::InetAddress(port),
                                                 "SoakServer", limits);
            server->setThreadCount(options.io_threads);
            server->setWorkerThreadCount(
                static_cast<std::size_t>(options.worker_threads));
            server->setWorkerQueueCapacity(4096);
            server_status = server->registerMethod(
                "Soak", "Echo",
                [](std::string_view payload, const RpcRequestContext&)
                    -> Result<std::string> { return std::string(payload); });
            if (server_status.ok()) {
                server_status = server->registerMethod(
                    "Soak", "MaybeKick",
                    [kick_counter, kick_events, kick_every = options.kick_every](
                        std::string_view payload, const RpcRequestContext&)
                        -> Result<std::string> {
                        const std::int64_t call_index = kick_counter->fetch_add(1) + 1;
                        if (kick_every > 0 && (call_index % kick_every) == 0) {
                            kick_events->fetch_add(1);
                            return std::string(4096U, 'x');
                        }
                        return std::string(payload);
                    });
            }
            if (server_status.ok()) {
                server->start();
            }
            std::lock_guard lock(init_mutex);
            initialized = true;
            init_cv.notify_all();
        });
        std::unique_lock lock(init_mutex);
        init_cv.wait(lock, [&] { return initialized; });
    }
    if (!server_status.ok()) {
        std::cerr << "server setup failed: " << server_status.toString() << '\n';
        return 1;
    }

    mmrpc::net::EventLoopThread pool_thread({}, "soak-client");
    auto* pool_loop = pool_thread.startLoop();

    int exit_code = 1;
    try {
        Endpoint endpoint;
        endpoint.id = "soak-endpoint";
        endpoint.host = "127.0.0.1";
        endpoint.port = port;
        endpoint.min_connections = options.min_connections;
        endpoint.max_connections = options.max_connections;
        endpoint.max_inflight_per_connection = options.max_inflight;
        endpoint.max_waiting_requests = options.max_waiting;
        endpoint.connect_timeout = 2000ms;
        endpoint.retry_initial_delay =
            std::chrono::milliseconds(options.reconnect_delay_ms);
        endpoint.retry_maximum_delay =
            std::chrono::milliseconds(std::max<std::int64_t>(options.retry_max_delay_ms,
                                                             options.reconnect_delay_ms));
        endpoint.max_slot_failures = options.max_slot_failures;

        auto created = RpcConnectionPool::create(pool_loop, endpoint, "SoakPool");
        if (!created.ok()) {
            throw std::runtime_error("RpcConnectionPool::create failed: " +
                                     created.status().toString());
        }
        auto pool = created.value();
        if (!pool->start().ok() || !pool->waitUntilReady(5s)) {
            throw std::runtime_error("pool failed to become ready");
        }

        RpcRetryOptions retry_options;
        retry_options.max_attempts = options.max_attempts;
        retry_options.initial_delay =
            std::chrono::milliseconds(options.retry_initial_delay_ms);
        retry_options.maximum_delay =
            std::chrono::milliseconds(options.retry_max_delay_ms);
        retry_options.multiplier = 2.0;
        const auto retry_status = pool->setRetryOptions(retry_options);
        if (!retry_status.ok()) {
            throw std::runtime_error("pool setRetryOptions failed: " +
                                     retry_status.toString());
        }

        // Wide bucket: at the default 1/200 failure rate every failure spends
        // 1 token while the following successes recover 200 * 0.05 = 10, so an
        // unthrottled run should keep retry_throttled at 0.
        mmrpc::rpc::RetryThrottleOptions throttle;
        throttle.enabled = true;
        throttle.max_tokens = 100.0;
        throttle.token_ratio = 0.05;
        const auto throttle_status = pool->setRetryThrottling(throttle);
        if (!throttle_status.ok()) {
            throw std::runtime_error("pool setRetryThrottling failed: " +
                                     throttle_status.toString());
        }

        const std::int64_t kicks_baseline = kick_events->load();
        std::atomic<std::int64_t> ok{0};
        std::atomic<std::int64_t> failed{0};
        std::atomic_bool stop{false};
        std::vector<std::thread> callers;
        callers.reserve(static_cast<std::size_t>(options.client_threads));
        std::latch start_barrier(1);
        const std::string payload(options.payload, 'p');
        const auto timeout = std::chrono::milliseconds(options.timeout_ms);

        for (int t = 0; t < options.client_threads; ++t) {
            callers.emplace_back([&] {
                RpcCallOptions call_options;
                call_options.idempotent = true;
                start_barrier.wait();
                while (!stop.load(std::memory_order_relaxed)) {
                    auto result =
                        pool->call("Soak", method, payload, timeout, call_options);
                    if (result.ok()) {
                        ok.fetch_add(1, std::memory_order_relaxed);
                    } else {
                        if (failed.fetch_add(1, std::memory_order_relaxed) < 5) {
                            std::cerr << "[soak] call failure: "
                                      << mmrpc::base::statusCodeName(result.status().code())
                                      << " " << result.status().message() << '\n';
                        }
                    }
                }
            });
        }

        const auto started = std::chrono::steady_clock::now();
        const auto deadline =
            started + std::chrono::seconds(options.duration_seconds);
        const auto sample_interval =
            std::chrono::seconds(options.sample_interval_seconds);
        std::vector<SoakSample> samples;
        auto next_sample = started;
        start_barrier.count_down();

        while (true) {
            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline) {
                break;
            }
            if (now >= next_sample) {
                const auto sample = collectSample(started, ok, failed, kicks_baseline,
                                                  kick_events, pool, server.get());
                printSample(sample);
                samples.push_back(sample);
                do {
                    next_sample += sample_interval;
                } while (next_sample <= now);
            }
            std::this_thread::sleep_until(std::min(next_sample, deadline));
        }

        stop.store(true, std::memory_order_relaxed);
        for (auto& caller : callers) {
            caller.join();
        }
        const double elapsed_s =
            std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();

        const auto final_sample = collectSample(started, ok, failed, kicks_baseline,
                                                kick_events, pool, server.get());
        printSample(final_sample);
        samples.push_back(final_sample);

        const auto pool_stats = pool->stats();
        const auto server_stats = server->stats();
        const auto pool_p50 = pool_stats.latency.quantileMs(0.50);
        const auto pool_p99 = pool_stats.latency.quantileMs(0.99);
        const auto pool_mean = pool_stats.latency.meanMs();

        pool->stop();
        pool.reset();

        // Baseline: first sample at/after warmup; fall back to the first sample.
        std::size_t baseline_index = 0;
        for (std::size_t i = 0; i < samples.size(); ++i) {
            if (samples[i].elapsed_s >= static_cast<double>(options.warmup_seconds)) {
                baseline_index = i;
                break;
            }
        }
        const SoakSample& initial = samples.front();
        const SoakSample& baseline = samples[baseline_index];
        const SoakSample& last = samples.back();
        std::int64_t max_rss_kb = baseline.rss_kb;
        int max_fds = baseline.fds;
        for (std::size_t i = baseline_index; i < samples.size(); ++i) {
            max_rss_kb = std::max(max_rss_kb, samples[i].rss_kb);
            if (samples[i].fds >= 0) {
                max_fds = std::max(max_fds, samples[i].fds);
            }
        }
        const std::int64_t rss_growth_kb =
            baseline.rss_kb > 0 ? std::max<std::int64_t>(0, max_rss_kb - baseline.rss_kb) : 0;
        const int fd_growth = (baseline.fds >= 0 && max_fds >= 0)
                                  ? std::max(0, max_fds - baseline.fds)
                                  : 0;

        const std::int64_t ok_count = ok.load();
        const std::int64_t failed_count = failed.load();
        const std::int64_t kicks = kick_events->load() - kicks_baseline;
        std::string failures;
        auto add_failure = [&failures](const std::string& reason) {
            if (!failures.empty()) {
                failures += "; ";
            }
            failures += reason;
        };
        if (failed_count != 0) {
            add_failure("failed=" + std::to_string(failed_count));
        }
        if (ok_count <= 0) {
            add_failure("ok=0");
        }
        if (options.kick_every > 0 && kicks <= 0) {
            add_failure("kicks=0");
        }
        if (rss_growth_kb > options.max_rss_growth_mb * 1024) {
            add_failure("rss_growth_kb=" + std::to_string(rss_growth_kb));
        }
        if (fd_growth > options.max_fd_growth) {
            add_failure("fd_growth=" + std::to_string(fd_growth));
        }
        if (last.server_active_calls != 0) {
            add_failure("server_active_calls=" + std::to_string(last.server_active_calls));
        }
        const bool passed = failures.empty();

        std::cout << "MMRPC_SOAK_DONE {\"duration_requested_s\": "
                  << options.duration_seconds
                  << ", \"elapsed_s\": " << std::fixed << std::setprecision(1) << elapsed_s
                  << ", \"requests\": " << (ok_count + failed_count)
                  << ", \"ok\": " << ok_count << ", \"failed\": " << failed_count
                  << ", \"throughput_rps\": " << std::setprecision(1)
                  << (elapsed_s > 0.0 ? static_cast<double>(ok_count) / elapsed_s : 0.0)
                  << ", \"kicks\": " << kicks
                  << ", \"max_attempts\": " << options.max_attempts
                  << ", \"retry_attempts\": " << pool_stats.retry_attempts
                  << ", \"retry_successes\": " << pool_stats.retry_successes
                  << ", \"retry_throttled\": " << pool_stats.retry_throttled
                  << ", \"pool_total_calls\": " << pool_stats.total_calls
                  << ", \"pool_failed_calls\": " << pool_stats.failed_calls
                  << ", \"evicted_slots\": " << pool_stats.evicted_slots
                  << ", \"connections\": " << pool_stats.connection_count
                  << ", \"connected\": " << pool_stats.connected_count
                  << ", \"pool_p50_ms\": " << std::setprecision(3) << pool_p50
                  << ", \"pool_p99_ms\": " << pool_p99
                  << ", \"pool_mean_ms\": " << pool_mean
                  << ", \"server_total_calls\": " << server_stats.total_calls
                  << ", \"server_total_errors\": " << server_stats.total_errors
                  << ", \"server_methods\": " << server_stats.methods.size()
                  << ", \"server_active_calls\": " << last.server_active_calls
                  << ", \"server_live_connections\": " << server_stats.live_connections
                  << ", \"rss_kb_initial\": " << initial.rss_kb
                  << ", \"rss_kb_baseline\": " << baseline.rss_kb
                  << ", \"rss_kb_final\": " << last.rss_kb
                  << ", \"rss_kb_max\": " << max_rss_kb
                  << ", \"rss_growth_kb\": " << rss_growth_kb
                  << ", \"max_rss_growth_kb_allowed\": " << options.max_rss_growth_mb * 1024
                  << ", \"fds_initial\": " << initial.fds
                  << ", \"fds_baseline\": " << baseline.fds
                  << ", \"fds_final\": " << last.fds
                  << ", \"fds_max\": " << max_fds
                  << ", \"fd_growth\": " << fd_growth
                  << ", \"max_fd_growth_allowed\": " << options.max_fd_growth
                  << ", \"samples\": " << samples.size()
                  << ", \"pass\": " << (passed ? "true" : "false")
                  << ", \"failure\": \"" << failures << "\"}\n";
        std::cout.flush();
        exit_code = passed ? 0 : 1;
    } catch (const std::exception& error) {
        std::cerr << "soak failed: " << error.what() << '\n';
        exit_code = 1;
    }

    // Destroy the server on its base loop before the EventLoopThread stops.
    {
        std::mutex stop_mutex;
        std::condition_variable stop_cv;
        bool stopped = false;
        server_base_loop->runInLoop([&] {
            server.reset();
            std::lock_guard lock(stop_mutex);
            stopped = true;
            stop_cv.notify_all();
        });
        std::unique_lock lock(stop_mutex);
        stop_cv.wait(lock, [&] { return stopped; });
    }
    return exit_code;
}
