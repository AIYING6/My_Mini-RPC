// My_Mini_RPC connection-pool + idempotent-retry benchmark.
//
// Question this answers:
//   1. pool: what throughput and latency does a shared RpcConnectionPool give
//      under synchronous multi-threaded callers over loopback?
//   2. retry: when the server force-closes connections on a fixed fraction of
//      requests (transport failures), how do non-idempotent and idempotent
//      calls compare? Idempotent calls should recover via RpcChannel retry;
//      non-idempotent calls should fail on the affected requests.
//
// Method
// ------
// * One RpcServer with a short max_payload_length (1 KiB). Echo returns the
//   payload. MaybeKick returns an oversized response every --kick-every calls,
//   which makes RpcServer fail response encoding and forceClose the connection
//   -- a deterministic transport failure without test-only hooks.
// * One shared RpcConnectionPool owned by a dedicated EventLoopThread. Each
//   client thread runs synchronous pool->call() in a loop. Client-side latency
//   is measured around pool->call(); pool-side latency/quantiles come from
//   RpcConnectionPool::stats() (the latency histogram added for observability).
// * Output: one line per arm, `MMRPC_POOL_BENCH {...}` (tagged JSON consumed
//   by scripts/bench_stats.py with --key mode).
//
// Usage:
//   mmrpc_pool_bench [--mode all|pool|retry_non_idempotent|retry_idempotent]
//                     [--port 0] [--client-threads 4] [--requests 10000]
//                     [--payload 64] [--io-threads 2] [--worker-threads 4]
//                     [--min-connections 1] [--max-connections 4]
//                     [--max-inflight 16] [--max-waiting 256]
//                     [--timeout-ms 5000] [--kick-every 200]
//                     [--max-attempts 8] [--retry-initial-delay-ms 10]
//                     [--retry-max-delay-ms 50] [--reconnect-delay-ms 10]
//                     [--max-slot-failures 1000]
//
// --port 0 probes for a free TCP port in 19600-19699.

#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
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

constexpr double kPercentile50 = 0.50;
constexpr double kPercentile90 = 0.90;
constexpr double kPercentile99 = 0.99;

struct Options {
    std::string mode{"all"};
    std::uint16_t port{0};
    int client_threads{4};
    std::int64_t requests{10000};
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
            if (flag == "--mode") {
                options.mode = next();
            } else if (flag == "--port") {
                options.port = static_cast<std::uint16_t>(std::stoi(next()));
            } else if (flag == "--client-threads") {
                options.client_threads = std::stoi(next());
            } else if (flag == "--requests") {
                options.requests = std::stoll(next());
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
            } else {
                usageError("unknown flag " + flag);
            }
        } catch (const std::exception&) {
            usageError("invalid numeric value for " + flag);
        }
    }
    if (options.mode != "all" && options.mode != "pool" &&
        options.mode != "retry_non_idempotent" && options.mode != "retry_idempotent") {
        usageError("--mode must be all, pool, retry_non_idempotent or retry_idempotent");
    }
    if (options.io_threads < 0 || options.io_threads > 64) {
        usageError("--io-threads must be in [0, 64]");
    }
    if (options.client_threads <= 0 || options.requests <= 0 || options.payload == 0 ||
        options.worker_threads <= 0 || options.timeout_ms <= 0) {
        usageError("client-threads/requests/payload/worker-threads/timeout-ms must be positive");
    }
    if (options.min_connections == 0 || options.max_connections < options.min_connections ||
        options.max_inflight == 0 || options.max_waiting == 0 ||
        options.max_slot_failures == 0 || options.max_attempts == 0) {
        usageError("invalid pool/retry size configuration");
    }
    if (options.retry_initial_delay_ms <= 0 ||
        options.retry_max_delay_ms < options.retry_initial_delay_ms ||
        options.reconnect_delay_ms <= 0) {
        usageError("invalid retry/reconnect delay configuration");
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
    for (std::uint16_t candidate = 19600; candidate < 19700; ++candidate) {
        if (portAvailable(candidate)) {
            return candidate;
        }
    }
    usageError("no free port in 19600-19699");
}

double percentile(const std::vector<double>& sorted, double q) {
    if (sorted.empty()) {
        return 0.0;
    }
    const double pos = q * static_cast<double>(sorted.size() - 1);
    const auto lower = static_cast<std::size_t>(pos);
    const auto upper = std::min(lower + 1, sorted.size() - 1);
    const double fraction = pos - static_cast<double>(lower);
    return sorted[lower] * (1.0 - fraction) + sorted[upper] * fraction;
}

struct ArmConfig {
    std::string mode;
    std::string method;
    bool idempotent{false};
    bool inject_kicks{false};
};

struct ArmOutput {
    std::string mode;
    std::int64_t requests{0};
    std::int64_t ok{0};
    std::int64_t failed{0};
    double elapsed_s{0.0};
    double client_p50_ms{0.0};
    double client_p90_ms{0.0};
    double client_p99_ms{0.0};
    double pool_p50_ms{0.0};
    double pool_p90_ms{0.0};
    double pool_p99_ms{0.0};
    double pool_mean_ms{0.0};
    std::size_t connections{0};
    std::size_t connected{0};
    std::size_t evicted_slots{0};
    std::size_t pool_total_calls{0};
    std::size_t waiting_requests{0};
    std::int64_t kick_every{0};
    std::int64_t kicks{0};
};

void printArm(const ArmOutput& arm, const Options& options) {
    std::cout << "MMRPC_POOL_BENCH {\"mode\": \"" << arm.mode << "\""
              << ", \"client_threads\": " << options.client_threads
              << ", \"requests\": " << arm.requests
              << ", \"ok\": " << arm.ok
              << ", \"failed\": " << arm.failed
              << ", \"elapsed_s\": " << std::fixed << std::setprecision(3) << arm.elapsed_s
              << ", \"throughput_rps\": " << std::setprecision(1)
              << (arm.elapsed_s > 0.0 ? static_cast<double>(arm.ok) / arm.elapsed_s : 0.0)
              << ", \"client_p50_ms\": " << std::setprecision(3) << arm.client_p50_ms
              << ", \"client_p90_ms\": " << arm.client_p90_ms
              << ", \"client_p99_ms\": " << arm.client_p99_ms
              << ", \"pool_p50_ms\": " << arm.pool_p50_ms
              << ", \"pool_p90_ms\": " << arm.pool_p90_ms
              << ", \"pool_p99_ms\": " << arm.pool_p99_ms
              << ", \"pool_mean_ms\": " << arm.pool_mean_ms
              << ", \"connections\": " << arm.connections
              << ", \"connected\": " << arm.connected
              << ", \"evicted_slots\": " << arm.evicted_slots
              << ", \"pool_total_calls\": " << arm.pool_total_calls
              << ", \"waiting_requests\": " << arm.waiting_requests
              << ", \"kick_every\": " << arm.kick_every
              << ", \"kicks\": " << arm.kicks
              << ", \"timeout_ms\": " << options.timeout_ms << "}\n";
    std::cout.flush();
}

ArmOutput runArm(const ArmConfig& arm, const Options& options, std::uint16_t port,
                 mmrpc::net::EventLoop* pool_loop,
                 const std::shared_ptr<std::atomic_int64_t>& kick_events) {
    Endpoint endpoint;
    endpoint.id = "pool-bench-" + arm.mode;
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

    auto created = RpcConnectionPool::create(pool_loop, endpoint, "PoolBench-" + arm.mode);
    if (!created.ok()) {
        throw std::runtime_error("RpcConnectionPool::create failed: " +
                                 created.status().toString());
    }
    auto pool = created.value();
    if (!pool->start().ok() || !pool->waitUntilReady(5s)) {
        throw std::runtime_error("pool failed to become ready: " + arm.mode);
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

    const std::int64_t kicks_before = kick_events->load();
    const std::int64_t base_quota = options.requests / options.client_threads;
    const std::int64_t remainder = options.requests % options.client_threads;

    std::atomic_int64_t ok{0};
    std::atomic_int64_t failed{0};
    std::vector<std::vector<double>> latencies(static_cast<std::size_t>(options.client_threads));
    // count == 1: only the driver releases the barrier; callers just wait.
    std::latch start_barrier(1);
    std::vector<std::thread> callers;
    callers.reserve(static_cast<std::size_t>(options.client_threads));
    const std::string payload(options.payload, 'p');
    const auto timeout = std::chrono::milliseconds(options.timeout_ms);

    for (int t = 0; t < options.client_threads; ++t) {
        const std::int64_t quota = base_quota + (t < remainder ? 1 : 0);
        callers.emplace_back([&, t, quota] {
            auto& samples = latencies[static_cast<std::size_t>(t)];
            samples.reserve(static_cast<std::size_t>(quota));
            RpcCallOptions call_options;
            call_options.idempotent = arm.idempotent;
            start_barrier.wait();
            for (std::int64_t i = 0; i < quota; ++i) {
                const auto started = std::chrono::steady_clock::now();
                auto result = pool->call("Bench", arm.method, payload, timeout, call_options);
                const auto elapsed = std::chrono::duration<double, std::milli>(
                    std::chrono::steady_clock::now() - started);
                samples.push_back(elapsed.count());
                if (result.ok()) {
                    ok.fetch_add(1);
                } else {
                    if (failed.fetch_add(1) < 5) {
                        std::cerr << "[pool_bench] " << arm.mode << " failure: "
                                  << mmrpc::base::statusCodeName(result.status().code())
                                  << " " << result.status().message() << "\n";
                    }
                }
            }
        });
    }

    const auto run_started = std::chrono::steady_clock::now();
    start_barrier.count_down();
    for (auto& caller : callers) {
        caller.join();
    }
    const double elapsed_s =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - run_started).count();

    const auto stats = pool->stats();

    std::vector<double> sorted_latencies;
    sorted_latencies.reserve(static_cast<std::size_t>(options.requests));
    for (auto& samples : latencies) {
        sorted_latencies.insert(sorted_latencies.end(), samples.begin(), samples.end());
    }
    std::sort(sorted_latencies.begin(), sorted_latencies.end());

    ArmOutput output;
    output.mode = arm.mode;
    output.requests = base_quota * options.client_threads + remainder;
    output.ok = ok.load();
    output.failed = failed.load();
    output.elapsed_s = elapsed_s;
    output.client_p50_ms = percentile(sorted_latencies, kPercentile50);
    output.client_p90_ms = percentile(sorted_latencies, kPercentile90);
    output.client_p99_ms = percentile(sorted_latencies, kPercentile99);
    output.pool_p50_ms = stats.latency.quantileMs(0.50);
    output.pool_p90_ms = stats.latency.quantileMs(0.90);
    output.pool_p99_ms = stats.latency.quantileMs(0.99);
    output.pool_mean_ms = stats.latency.meanMs();
    output.connections = stats.connection_count;
    output.connected = stats.connected_count;
    output.evicted_slots = stats.evicted_slots;
    output.pool_total_calls = stats.total_calls;
    output.waiting_requests = stats.waiting_requests;
    output.kick_every = arm.inject_kicks ? options.kick_every : 0;
    output.kicks = arm.inject_kicks ? (kick_events->load() - kicks_before) : 0;

    pool->stop();
    pool.reset();
    return output;
}

}  // namespace

int main(int argc, char* argv[]) {
    const Options options = parseOptions(argc, argv);
    const std::uint16_t port = pickPort(options.port);

    std::cerr << "[pool_bench] mode=" << options.mode << " port=" << port
              << " client_threads=" << options.client_threads
              << " requests=" << options.requests << " payload=" << options.payload << "B"
              << " io_threads=" << options.io_threads
              << " worker_threads=" << options.worker_threads
              << " min/max conns=" << options.min_connections << "/"
              << options.max_connections << " max_inflight=" << options.max_inflight
              << " kick_every=" << options.kick_every
              << " max_attempts=" << options.max_attempts << '\n';

    // Server lifecycle: created/started/destroyed inside its base loop thread.
    mmrpc::net::EventLoopThread server_base_thread({}, "pool-bench-server-base");
    auto* server_base_loop = server_base_thread.startLoop();

    auto kick_counter = std::make_shared<std::atomic_int64_t>(0);
    auto kick_events = std::make_shared<std::atomic_int64_t>(0);

    std::unique_ptr<RpcServer> server;
    mmrpc::base::Status server_status;
    {
        std::mutex init_mutex;
        std::condition_variable init_cv;
        bool initialized = false;
        server_base_loop->runInLoop([&] {
            // Small response cap: MaybeKick returns 4 KiB, failing encode and
            // making the server forceClose the connection (transport failure).
            mmrpc::rpc::CodecLimits limits;
            limits.max_payload_length = 1024U;
            server = std::make_unique<RpcServer>(server_base_loop,
                                                 mmrpc::net::InetAddress(port),
                                                 "PoolBenchServer", limits);
            server->setThreadCount(options.io_threads);
            server->setWorkerThreadCount(
                static_cast<std::size_t>(options.worker_threads));
            server->setWorkerQueueCapacity(4096);
            server_status = server->registerMethod(
                "Bench", "Echo",
                [](std::string_view payload, const RpcRequestContext&)
                    -> Result<std::string> { return std::string(payload); });
            if (server_status.ok()) {
                server_status = server->registerMethod(
                    "Bench", "MaybeKick",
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

    mmrpc::net::EventLoopThread pool_thread({}, "pool-bench-client");
    auto* pool_loop = pool_thread.startLoop();

    std::vector<ArmConfig> arms;
    if (options.mode == "all" || options.mode == "pool") {
        arms.push_back({"pool", "Echo", false, false});
    }
    if (options.mode == "all" || options.mode == "retry_non_idempotent") {
        arms.push_back({"retry_non_idempotent", "MaybeKick", false, true});
    }
    if (options.mode == "all" || options.mode == "retry_idempotent") {
        arms.push_back({"retry_idempotent", "MaybeKick", true, true});
    }

    int exit_code = 0;
    try {
        for (const auto& arm : arms) {
            const auto output = runArm(arm, options, port, pool_loop, kick_events);
            printArm(output, options);
        }
    } catch (const std::exception& error) {
        std::cerr << "benchmark failed: " << error.what() << '\n';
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
