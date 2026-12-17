#include "mmrpc/rpc/service_discovery.h"

#include "mmrpc/json/value.h"

#include <arpa/inet.h>

#include <cmath>
#include <fstream>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <unordered_set>
#include <utility>

namespace mmrpc::rpc {
namespace {

const mmrpc::json::Value& requireField(const mmrpc::json::Value::Object& object, std::string_view name,
                              std::string_view context) {
    const auto iterator = object.find(name);
    if (iterator == object.end()) {
        throw std::invalid_argument(std::string(context) + " is missing field '" +
                                    std::string(name) + "'");
    }
    return iterator->second;
}

void rejectUnknownFields(const mmrpc::json::Value::Object& object,
                         std::initializer_list<std::string_view> allowed,
                         std::string_view context) {
    for (const auto& [key, value] : object) {
        (void)value;
        bool known = false;
        for (const auto item : allowed) {
            if (key == item) {
                known = true;
                break;
            }
        }
        if (!known) {
            throw std::invalid_argument(std::string(context) + " contains unknown field '" + key + "'");
        }
    }
}

const mmrpc::json::Value::Object& requireObject(const mmrpc::json::Value& value, std::string_view context) {
    if (!value.isObject()) {
        throw std::invalid_argument(std::string(context) + " must be a JSON object");
    }
    return value.asObject();
}

const mmrpc::json::Value::Array& requireArray(const mmrpc::json::Value& value, std::string_view context) {
    if (!value.isArray()) {
        throw std::invalid_argument(std::string(context) + " must be a JSON array");
    }
    return value.asArray();
}

std::string requireString(const mmrpc::json::Value& value, std::string_view context) {
    if (!value.isString()) {
        throw std::invalid_argument(std::string(context) + " must be a string");
    }
    if (value.asString().empty()) {
        throw std::invalid_argument(std::string(context) + " must not be empty");
    }
    return value.asString();
}

std::int64_t requireInteger(const mmrpc::json::Value& value, std::string_view context) {
    if (!value.isNumber()) {
        throw std::invalid_argument(std::string(context) + " must be an integer");
    }
    const double number = value.asNumber();
    if (!std::isfinite(number) || std::trunc(number) != number ||
        number < static_cast<double>(std::numeric_limits<std::int64_t>::min()) ||
        number > static_cast<double>(std::numeric_limits<std::int64_t>::max())) {
        throw std::invalid_argument(std::string(context) + " must be an integer in int64 range");
    }
    return static_cast<std::int64_t>(number);
}

std::int64_t optionalInteger(const mmrpc::json::Value::Object& object, std::string_view name,
                             std::int64_t default_value, std::string_view context) {
    const auto iterator = object.find(name);
    if (iterator == object.end()) {
        return default_value;
    }
    return requireInteger(iterator->second,
                          std::string(context) + "." + std::string(name));
}

template <typename T>
T checkedPositive(std::int64_t value, std::string_view context) {
    if (value <= 0) {
        throw std::invalid_argument(std::string(context) + " must be positive");
    }
    if (static_cast<std::uint64_t>(value) >
        static_cast<std::uint64_t>(std::numeric_limits<T>::max())) {
        throw std::invalid_argument(std::string(context) + " is out of range");
    }
    return static_cast<T>(value);
}

bool validIpv4(const std::string& host) {
    in_addr address{};
    return ::inet_pton(AF_INET, host.c_str(), &address) == 1;
}

std::shared_ptr<const ServiceDiscoverySnapshot> parseSnapshot(std::string_view text) {
    auto parsed = mmrpc::json::parse(text);
    if (!parsed.ok()) {
        throw std::invalid_argument(parsed.status().message());
    }
    const mmrpc::json::Value& root = parsed.value();
    const auto& root_object = requireObject(root, "Root config");
    rejectUnknownFields(root_object, {"version", "services"}, "Root config");

    auto snapshot = std::make_shared<ServiceDiscoverySnapshot>();
    const auto version = requireInteger(requireField(root_object, "version", "Root config"),
                                        "version");
    snapshot->version = checkedPositive<std::uint64_t>(version, "version");

    const auto& services =
        requireArray(requireField(root_object, "services", "Root config"), "services");
    if (services.empty()) {
        throw std::invalid_argument("services must not be empty");
    }

    for (std::size_t service_index = 0; service_index < services.size(); ++service_index) {
        const std::string service_context = "services[" + std::to_string(service_index) + "]";
        const auto& service_object = requireObject(services[service_index], service_context);
        rejectUnknownFields(service_object, {"name", "endpoints"}, service_context);
        const std::string service_name = requireString(
            requireField(service_object, "name", service_context), service_context + ".name");
        if (snapshot->services.contains(service_name)) {
            throw std::invalid_argument("Duplicate service name: " + service_name);
        }

        const auto& endpoint_values = requireArray(
            requireField(service_object, "endpoints", service_context),
            service_context + ".endpoints");
        if (endpoint_values.empty()) {
            throw std::invalid_argument(service_context + ".endpoints must not be empty");
        }

        std::vector<Endpoint> endpoints;
        endpoints.reserve(endpoint_values.size());
        std::unordered_set<std::string> endpoint_ids;
        for (std::size_t endpoint_index = 0; endpoint_index < endpoint_values.size();
             ++endpoint_index) {
            const std::string endpoint_context = service_context + ".endpoints[" +
                                                 std::to_string(endpoint_index) + "]";
            const auto& endpoint_object =
                requireObject(endpoint_values[endpoint_index], endpoint_context);
            rejectUnknownFields(
                endpoint_object,
                {"id", "host", "port", "min_connections", "max_connections",
                 "max_inflight_per_connection", "max_waiting_requests",
                 "connect_timeout_ms", "retry_initial_delay_ms",
                 "retry_maximum_delay_ms", "max_slot_failures"},
                endpoint_context);

            Endpoint endpoint;
            endpoint.id = requireString(requireField(endpoint_object, "id", endpoint_context),
                                        endpoint_context + ".id");
            if (!endpoint_ids.insert(endpoint.id).second) {
                throw std::invalid_argument("Service " + service_name +
                                            " contains duplicate endpoint ID: " + endpoint.id);
            }
            endpoint.host = requireString(
                requireField(endpoint_object, "host", endpoint_context),
                endpoint_context + ".host");
            if (!validIpv4(endpoint.host)) {
                throw std::invalid_argument(endpoint_context +
                                            ".host must be a valid IPv4 literal");
            }
            endpoint.port = checkedPositive<std::uint16_t>(
                requireInteger(requireField(endpoint_object, "port", endpoint_context),
                               endpoint_context + ".port"),
                endpoint_context + ".port");

            endpoint.min_connections = checkedPositive<std::size_t>(
                optionalInteger(endpoint_object, "min_connections", 1, endpoint_context),
                endpoint_context + ".min_connections");
            endpoint.max_connections = checkedPositive<std::size_t>(
                optionalInteger(endpoint_object, "max_connections", 4, endpoint_context),
                endpoint_context + ".max_connections");
            if (endpoint.max_connections < endpoint.min_connections) {
                throw std::invalid_argument(endpoint_context +
                                            ".max_connections must not be less than min_connections");
            }
            endpoint.max_inflight_per_connection = checkedPositive<std::size_t>(
                optionalInteger(endpoint_object, "max_inflight_per_connection", 64,
                                endpoint_context),
                endpoint_context + ".max_inflight_per_connection");
            endpoint.max_waiting_requests = checkedPositive<std::size_t>(
                optionalInteger(endpoint_object, "max_waiting_requests", 1024,
                                endpoint_context),
                endpoint_context + ".max_waiting_requests");
            endpoint.connect_timeout = std::chrono::milliseconds(
                checkedPositive<std::int64_t>(
                    optionalInteger(endpoint_object, "connect_timeout_ms", 1000,
                                    endpoint_context),
                    endpoint_context + ".connect_timeout_ms"));
            endpoint.retry_initial_delay = std::chrono::milliseconds(
                checkedPositive<std::int64_t>(
                    optionalInteger(endpoint_object, "retry_initial_delay_ms", 100,
                                    endpoint_context),
                    endpoint_context + ".retry_initial_delay_ms"));
            endpoint.retry_maximum_delay = std::chrono::milliseconds(
                checkedPositive<std::int64_t>(
                    optionalInteger(endpoint_object, "retry_maximum_delay_ms", 5000,
                                    endpoint_context),
                    endpoint_context + ".retry_maximum_delay_ms"));
            if (endpoint.retry_maximum_delay < endpoint.retry_initial_delay) {
                throw std::invalid_argument(
                    endpoint_context +
                    ".retry_maximum_delay_ms must not be less than retry_initial_delay_ms");
            }
            endpoint.max_slot_failures = checkedPositive<std::size_t>(
                optionalInteger(endpoint_object, "max_slot_failures", 3, endpoint_context),
                endpoint_context + ".max_slot_failures");
            endpoints.push_back(std::move(endpoint));
        }
        snapshot->services.emplace(service_name, std::move(endpoints));
    }

    snapshot->loaded_at = std::chrono::system_clock::now();
    return snapshot;
}

base::Status loadFile(const std::filesystem::path& path,
                      std::shared_ptr<const ServiceDiscoverySnapshot>* output) {
    std::ifstream input(path, std::ios::binary);
    if (!input.is_open()) {
        return {base::StatusCode::kNotFound,
                "Failed to open service-discovery config: " + path.string()};
    }
    std::ostringstream buffer;
    buffer << input.rdbuf();
    if (!input.good() && !input.eof()) {
        return {base::StatusCode::kInternal,
                "Failed to read service-discovery config: " + path.string()};
    }

    try {
        *output = parseSnapshot(buffer.str());
        return base::Status::okStatus();
    } catch (const std::exception& exception) {
        return {base::StatusCode::kInvalidArgument,
                "Service-discovery config validation failed: " + std::string(exception.what())};
    }
}

}  // namespace

const std::vector<Endpoint>* ServiceDiscoverySnapshot::find(std::string_view service) const {
    const auto iterator = services.find(std::string(service));
    return iterator == services.end() ? nullptr : &iterator->second;
}

JsonServiceDiscovery::JsonServiceDiscovery(std::filesystem::path config_path,
                                           std::chrono::milliseconds poll_interval)
    : config_path_(std::move(config_path)), poll_interval_(poll_interval) {
    if (poll_interval_ < std::chrono::milliseconds(50)) {
        poll_interval_ = std::chrono::milliseconds(50);
    }
    snapshot_.store(std::shared_ptr<const ServiceDiscoverySnapshot>{});
    last_status_ = {base::StatusCode::kUnavailable, "Service discovery has not loaded a config yet"};
}

JsonServiceDiscovery::~JsonServiceDiscovery() { stop(); }

base::Status JsonServiceDiscovery::loadOnce() {
    std::shared_ptr<const ServiceDiscoverySnapshot> next_snapshot;
    base::Status status = loadFile(config_path_, &next_snapshot);
    if (status.ok()) {
        snapshot_.store(next_snapshot);
    }
    updateLastStatus(status);

    ReloadCallback callback;
    {
        std::lock_guard lock(callback_mutex_);
        callback = reload_callback_;
    }
    if (callback) {
        callback(status.ok() ? std::move(next_snapshot) : snapshot(), status);
    }
    return status;
}

void JsonServiceDiscovery::start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) {
        return;
    }
    watcher_ = std::thread([this] { watchLoop(); });
}

void JsonServiceDiscovery::stop() {
    if (!running_.exchange(false)) {
        return;
    }
    if (watcher_.joinable()) {
        watcher_.join();
    }
}

void JsonServiceDiscovery::setReloadCallback(ReloadCallback callback) {
    std::lock_guard lock(callback_mutex_);
    reload_callback_ = std::move(callback);
}

std::shared_ptr<const ServiceDiscoverySnapshot> JsonServiceDiscovery::snapshot() const {
    return snapshot_.load();
}

base::Status JsonServiceDiscovery::lastStatus() const {
    std::lock_guard lock(status_mutex_);
    return last_status_;
}

void JsonServiceDiscovery::watchLoop() {
    std::filesystem::file_time_type last_write_time{};
    bool have_write_time = false;

    (void)loadOnce();
    std::error_code error;
    const auto initial_time = std::filesystem::last_write_time(config_path_, error);
    if (!error) {
        last_write_time = initial_time;
        have_write_time = true;
    }

    while (running_.load()) {
        std::this_thread::sleep_for(poll_interval_);
        if (!running_.load()) {
            break;
        }

        error.clear();
        const auto current_time = std::filesystem::last_write_time(config_path_, error);
        if (error) {
            updateLastStatus({base::StatusCode::kNotFound,
                              "Failed to read service-discovery config mtime: " + error.message()});
            continue;
        }
        if (!have_write_time || current_time != last_write_time) {
            last_write_time = current_time;
            have_write_time = true;
            (void)loadOnce();
        }
    }
}

void JsonServiceDiscovery::updateLastStatus(base::Status status) {
    std::lock_guard lock(status_mutex_);
    last_status_ = std::move(status);
}

}  // namespace mmrpc::rpc
