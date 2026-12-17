#!/usr/bin/env bash
set -euo pipefail

server_path="${1:-build/debug/bin/mmrpc_rpc_server}"
client_path="${2:-build/debug/bin/mmrpc_rpc_pool_client}"
port="${3:-18896}"
config_path="${4:-config/services.json}"

for path in "${server_path}" "${client_path}"; do
    if [[ ! -x "${path}" ]]; then
        echo "binary not found or not executable: ${path}"
        echo "Build first: cmake --preset debug && cmake --build --preset debug"
        exit 1
    fi
done

runtime_config="$(mktemp --suffix=.json)"
server_log="$(mktemp)"
cleanup() {
    if [[ -n "${server_pid:-}" ]]; then
        kill -INT "${server_pid}" >/dev/null 2>&1 || true
        wait "${server_pid}" >/dev/null 2>&1 || true
    fi
    rm -f "${runtime_config}" "${server_log}"
}
trap cleanup EXIT

# Rewrite the configured port at runtime so test ports and the sample config do not interfere.
sed -E "s/\"port\": [0-9]+/\"port\": ${port}/" "${config_path}" >"${runtime_config}"

"${server_path}" "${port}" >"${server_log}" 2>&1 &
server_pid=$!

for _ in $(seq 1 100); do
    if grep -q "My_Mini_RPC example server started" "${server_log}"; then
        break
    fi
    if ! kill -0 "${server_pid}" >/dev/null 2>&1; then
        cat "${server_log}"
        echo "RPC server failed to start."
        exit 1
    fi
    sleep 0.05
done

client_output="$("${client_path}" "${runtime_config}")"
echo "${client_output}"
if [[ "${client_output}" != *"pool + service-discovery integration demo succeeded"* ]]; then
    cat "${server_log}"
    echo "pool + service-discovery integration demo failed."
    exit 1
fi
