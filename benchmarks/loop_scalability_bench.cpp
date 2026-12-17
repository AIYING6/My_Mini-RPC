// My_Mini_RPC one-loop-per-thread scalability benchmark.
//
// Question this answers: does RpcServer throughput scale when the number of IO
// EventLoop threads grows from 0 (all connections live on the accept loop)
// to 1, 2 and 4, with everything else held constant?
//
// Method
// ------
// * Server: one RpcServer. --io-threads N maps to server.setThreadCount(N).
//   The handler is a pure echo running on a WorkerPool fixed at 1 thread, so
//   handler capacity is a constant rather than a variable: the only thing
//   that changes between arms is how many loops own sockets.
// * Client: --client-threads EventLoopThreads (default 4) x --conns-per-thread
//   RpcChannels each. Every channel keeps --pipelining requests in flight via
//   callAsync until its share of --requests has completed. The client side is
//   deliberately over-provisioned relative to the server so the server is the
//   bottleneck being measured.
// * Each in-process round re-establishes connections. The driver script runs
//   the whole binary several times and feeds the output through
//   scripts/bench_stats.py for median / spread.
//
// Output: one line per round, `MMRPC_LOOP_BENCH {...}`, in the tagged-JSON
// shape bench_stats.py consumes.
//
// Usage:
//   mmrpc_loop_bench --io-threads 4 [--port 0] [--client-threads 4]
//                     [--conns-per-thread 8] [--pipelining 4]
//                     [--requests 200000] [--payload 64] [--rounds 3]
//
// --port 0 (default) probes for a free TCP port in 19500-19599 so repeated
// runs do not collide on TIME_WAIT sockets.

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
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "mmrpc/base/result.h"
#include "mmrpc/base/status.h"
#include "mmrpc/net/event_loop.h"
#include "mmrpc/net/event_loop_thread.h"
#include "mmrpc/net/inet_address.h"
#include "mmrpc/rpc/rpc_channel.h"
#include "mmrpc/rpc/rpc_server.h"

namespace {

constexpr double kPercentile50 = 0.50;
constexpr double kPercentile99 = 0.99;

struct Options {
    int io_threads{2};
    std::uint16_t port{0};
    int client_threads{4};
    int conns_per_thread{8};
    int pipelining{4};
    std::int64_t requests{200000};
    std::size_t payload{64};
    int rounds{3};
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
            if (flag == "--io-threads") {
                options.io_threads = std::stoi(next());
            } else if (flag == "--port") {
                options.port = static_cast<std::uint16_t>(std::stoi(next()));
            } else if (flag == "--client-threads") {
                options.client_threads = std::stoi(next());
            } else if (flag == "--conns-per-thread") {
                options.conns_per_thread = std::stoi(next());
            } else if (flag == "--pipelining") {
                options.pipelining = std::stoi(next());
            } else if (flag == "--requests") {
                options.requests = std::stoll(next());
            } else if (flag == "--payload") {
                options.payload = static_cast<std::size_t>(std::stoul(next()));
            } else if (flag == "--rounds") {
                options.rounds = std::stoi(next());
            } else {
                usageError("unknown flag " + flag);
            }
        } catch (const std::exception&) {
            usageError("invalid numeric value for " + flag);
        }
    }
    if (options.io_threads < 0 || options.io_threads > 64) {
        usageError("--io-threads must be in [0, 64]");
    }
    if (options.client_threads <= 0 || options.conns_per_thread <= 0 ||
        options.pipelining <= 0 || options.requests <= 0 || options.rounds <= 0 ||
        options.payload == 0) {
        usageError(
            "client-threads/conns-per-thread/pipelining/requests/rounds/payload must be positive");
    }
    return options;
}

// Bind-test a port the same way the integration tests do, so the benchmark
// does not fight TIME_WAIT sockets left behind by a previous run.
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
    for (std::uint16_t candidate = 19500; candidate < 19600; ++candidate) {
        if (portAvailable(candidate)) {
            return candidate;
        }
    }
    usageError("no free port in 19500-19599");
}

double percentile(const std::vector<double>& sorted, double q) {
    if (sorted.empty()) {
        return 0.0;
    }
    const double pos = q * static_cast<double>(sorted.size() - 1);
    const auto lower = static_cast<std::size_t>(pos);
    const auto upper = std::min(lower + 1, sorted.size() - 1);
    const double frac = pos - static_cast<double>(lower);
    return sorted[lower] * (1.0 - frac) + sorted[upper] * frac;
}

struct RoundStats {
    std::atomic_int64_t completed{0};
    std::atomic_int64_t failed{0};
    std::mutex latency_mutex;
    std::vector<double> latencies_ms;
};

// Per-channel driver. All callbacks run on the channel's own EventLoop, so
// `in_flight` and `issued` are only ever touched from one thread.
struct ChannelDriver {
    std::shared_ptr<mmrpc::rpc::RpcChannel> channel;
    mmrpc::net::EventLoop* loop{nullptr};
    RoundStats* stats{nullptr};
    std::string payload;
    std::int64_t quota{0};      // requests this channel is responsible for
    std::int64_t issued{0};
    std::chrono::milliseconds timeout{5000};
};

void issue(ChannelDriver* driver) {
    if (driver->issued >= driver->quota) {
        return;
    }
    ++driver->issued;
    auto* stats = driver->stats;
    const auto start = std::chrono::steady_clock::now();
    // The handle is only needed for cancellation, which this benchmark never
    // exercises; the callback owns completion accounting.
    (void)driver->channel->callAsync(
        "Bench", "Echo", driver->payload, driver->timeout,
        [driver, stats, start](mmrpc::base::Result<mmrpc::rpc::RpcResponse> result) {
            if (result.ok()) {
                const auto elapsed = std::chrono::duration<double, std::milli>(
                    std::chrono::steady_clock::now() - start);
                {
                    std::lock_guard lock(stats->latency_mutex);
                    stats->latencies_ms.push_back(elapsed.count());
                }
            } else {
                stats->failed.fetch_add(1);
            }
            stats->completed.fetch_add(1);
            issue(driver);
        });
}

}  // namespace

int main(int argc, char* argv[]) {
    const Options options = parseOptions(argc, argv);
    const std::uint16_t port = pickPort(options.port);

    std::cerr << "[loop_bench] io_threads=" << options.io_threads << " port=" << port
              << " client_threads=" << options.client_threads
              << " conns/thread=" << options.conns_per_thread
              << " pipelining=" << options.pipelining << " requests=" << options.requests
              << " payload=" << options.payload << "B rounds=" << options.rounds << '\n';

    // Server lives across all rounds so loop-thread startup cost is not
    // counted; connections are re-established every round.
    //
    // Both RpcServer::start() and ~TcpServer() assert that they run on the
    // base loop thread, so the server object is owned by a unique_ptr and
    // created/started/destroyed via runInLoop from inside the loop. The
    // EventLoopThread is declared first so it is destroyed last.
    mmrpc::net::EventLoopThread server_base_thread({}, "bench-server-base");
    auto* server_base_loop = server_base_thread.startLoop();

    const std::string reply(options.payload, 'x');
    std::unique_ptr<mmrpc::rpc::RpcServer> server;
    mmrpc::base::Status server_status;
    {
        std::mutex init_mutex;
        std::condition_variable init_cv;
        bool initialized = false;
        server_base_loop->runInLoop([&] {
            server = std::make_unique<mmrpc::rpc::RpcServer>(
                server_base_loop, mmrpc::net::InetAddress(port), "LoopBenchServer");
            server->setThreadCount(options.io_threads);
            server->setWorkerThreadCount(1);
            server->setWorkerQueueCapacity(4096);
            server_status = server->registerMethod(
                "Bench", "Echo",
                [&reply](std::string_view, const mmrpc::rpc::RpcRequestContext&)
                    -> mmrpc::base::Result<std::string> { return reply; });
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

    const int total_channels = options.client_threads * options.conns_per_thread;
    const std::int64_t quota = options.requests / total_channels;
    if (quota == 0) {
        std::cerr << "--requests too small for " << total_channels << " channels\n";
        return 2;
    }

    for (int round = 1; round <= options.rounds; ++round) {
        RoundStats stats;
        // Declared before client_threads so drivers outlive the loops that
        // run their callbacks (destructors run in reverse declaration order).
        std::vector<ChannelDriver> drivers;
        std::vector<std::unique_ptr<mmrpc::net::EventLoopThread>> client_threads;
        drivers.reserve(static_cast<std::size_t>(total_channels));

        const std::string request_payload(options.payload, 'p');

        std::vector<mmrpc::net::EventLoop*> client_loops;
        for (int t = 0; t < options.client_threads; ++t) {
            client_threads.push_back(std::make_unique<mmrpc::net::EventLoopThread>(
                mmrpc::net::EventLoopThread::ThreadInitCallback{},
                "bench-client-" + std::to_string(t)));
            auto* loop = client_threads.back()->startLoop();
            client_loops.push_back(loop);
            for (int c = 0; c < options.conns_per_thread; ++c) {
                ChannelDriver driver;
                driver.channel = mmrpc::rpc::RpcChannel::create(
                    loop, mmrpc::net::InetAddress("127.0.0.1", port),
                    "bench-c" + std::to_string(t) + "-" + std::to_string(c));
                driver.loop = loop;
                driver.stats = &stats;
                driver.payload = request_payload;
                driver.quota = quota;
                driver.timeout = std::chrono::milliseconds(5000);
                driver.channel->connect();
                drivers.push_back(std::move(driver));
            }
        }

        // Connect phase is not timed.
        for (auto& driver : drivers) {
            if (!driver.channel->waitUntilConnected(std::chrono::milliseconds(5000))) {
                std::cerr << "round " << round << ": channel failed to connect\n";
                return 1;
            }
        }

        const auto start = std::chrono::steady_clock::now();
        // callAsync must run on the channel's own EventLoop. Each client loop
        // gets one functor that fires the initial pipelined burst for every
        // channel it owns, so the start barrier is per-loop rather than per-channel.
        for (int t = 0; t < options.client_threads; ++t) {
            auto* loop = client_loops[static_cast<std::size_t>(t)];
            const std::size_t first =
                static_cast<std::size_t>(t) * static_cast<std::size_t>(options.conns_per_thread);
            const int pipelining = options.pipelining;
            loop->queueInLoop([&drivers, first, pipelining, conns = options.conns_per_thread]() {
                for (int c = 0; c < conns; ++c) {
                    ChannelDriver* driver = &drivers[first + static_cast<std::size_t>(c)];
                    for (int p = 0; p < pipelining; ++p) {
                        issue(driver);
                    }
                }
            });
        }

        // Round finishes when every channel has burned its quota.
        const std::int64_t expected = quota * total_channels;
        while (stats.completed.load() < expected) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        const auto elapsed =
            std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();

        std::vector<double> sorted_latencies;
        {
            std::lock_guard lock(stats.latency_mutex);
            sorted_latencies = stats.latencies_ms;
        }
        std::sort(sorted_latencies.begin(), sorted_latencies.end());

        const std::int64_t ok = stats.completed.load() - stats.failed.load();
        std::cout << "MMRPC_LOOP_BENCH {\"io_threads\": " << options.io_threads
                  << ", \"round\": " << round << ", \"requests\": " << expected
                  << ", \"ok\": " << ok << ", \"failed\": " << stats.failed.load()
                  << ", \"elapsed_s\": " << std::fixed << std::setprecision(3) << elapsed
                  << ", \"throughput_rps\": " << std::setprecision(1)
                  << static_cast<double>(ok) / elapsed
                  << ", \"p50_ms\": " << std::setprecision(3)
                  << percentile(sorted_latencies, kPercentile50) << ", \"p99_ms\": "
                  << std::setprecision(3) << percentile(sorted_latencies, kPercentile99)
                  << "}\n";
        std::cout.flush();

        // Teardown order matters (see the Fixture destructor in
        // tests/rpc_integration_test.cpp): RpcChannel must die while its loop
        // is still alive, because ~TcpClient::stop() waits on the loop to
        // finish closing the socket. Only then may the EventLoopThread go.
        drivers.clear();
        client_threads.clear();
    }

    // ~TcpServer() must run on the base loop; destroy the server there and
    // wait for it before the EventLoopThread shuts the loop down.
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

    return 0;
}
