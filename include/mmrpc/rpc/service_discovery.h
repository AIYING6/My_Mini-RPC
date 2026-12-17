#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include "mmrpc/base/noncopyable.h"
#include "mmrpc/base/status.h"
#include "mmrpc/rpc/endpoint.h"

namespace mmrpc::rpc {

/**
 * @brief 一次完整且不可变的服务发现视图。
 *
 * 热更新不会在原对象上原地修改，而是构造新 Snapshot，校验成功后一次性替换。
 */
struct ServiceDiscoverySnapshot {
    std::uint64_t version{0};
    std::unordered_map<std::string, std::vector<Endpoint>> services;
    std::chrono::system_clock::time_point loaded_at;

    [[nodiscard]] const std::vector<Endpoint>* find(std::string_view service) const;
};

/**
 * @brief 从 JSON 文件读取服务与 Endpoint，校验后原子替换不可变 Snapshot，并按 mtime 热更新。
 *
 * 当前边界：
 *   V1 使用自包含的严格 JSON 解析器，配置只支持静态 IPv4 地址；etcd、DNS 和 Consul
 *   属于后续控制面扩展。
 */
class JsonServiceDiscovery final : private base::NonCopyable {
  public:
    using ReloadCallback = std::function<void(
        std::shared_ptr<const ServiceDiscoverySnapshot> snapshot,
        const base::Status& status)>;

    explicit JsonServiceDiscovery(
        std::filesystem::path config_path,
        std::chrono::milliseconds poll_interval = std::chrono::milliseconds(500));
    ~JsonServiceDiscovery();

    [[nodiscard]] base::Status loadOnce();
    void start();
    void stop();

    void setReloadCallback(ReloadCallback callback);

    [[nodiscard]] std::shared_ptr<const ServiceDiscoverySnapshot> snapshot() const;
    [[nodiscard]] base::Status lastStatus() const;
    [[nodiscard]] const std::filesystem::path& configPath() const noexcept {
        return config_path_;
    }

  private:
    void watchLoop();
    void updateLastStatus(base::Status status);

    std::filesystem::path config_path_;
    std::chrono::milliseconds poll_interval_;
    std::atomic_bool running_{false};
    std::thread watcher_;

    std::atomic<std::shared_ptr<const ServiceDiscoverySnapshot>> snapshot_;
    mutable std::mutex status_mutex_;
    base::Status last_status_;
    mutable std::mutex callback_mutex_;
    ReloadCallback reload_callback_;
};

}  // namespace mmrpc::rpc
