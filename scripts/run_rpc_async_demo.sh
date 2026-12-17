#!/usr/bin/env bash
set -euo pipefail

server_path="${1:-build/debug/bin/mmrpc_rpc_async_server}"
client_path="${2:-build/debug/bin/mmrpc_rpc_async_client}"
port="${3:-18895}"

if [[ ! -x "${server_path}" || ! -x "${client_path}" ]]; then
    echo "async RPC example binaries not found; build them first."
    exit 1
fi

server_log="$(mktemp)"
"${server_path}" "${port}" >"${server_log}" 2>&1 &
server_pid=$!

cleanup() {
    kill -INT "${server_pid}" >/dev/null 2>&1 || true
    wait "${server_pid}" >/dev/null 2>&1 || true
    rm -f "${server_log}"
}
trap cleanup EXIT

for _ in $(seq 1 80); do
    if grep -q "async/coroutine example server started" "${server_log}"; then
        break
    fi
    if ! kill -0 "${server_pid}" >/dev/null 2>&1; then
        cat "${server_log}"
        echo "async RPC server failed to start."
        exit 1
    fi
    sleep 0.05
done

client_output="$("${client_path}" 127.0.0.1 "${port}")"
echo "${client_output}"

if [[ "${client_output}" != *"deadline/cancel/worker/coroutine demo succeeded"* ]]; then
    cat "${server_log}"
    echo "async RPC integration test failed."
    exit 1
fi

for _ in $(seq 1 40); do
    if grep -q "server handler observed cancel" "${server_log}"; then
        break
    fi
    sleep 0.05
done

if ! grep -q "server handler observed cancel" "${server_log}"; then
    cat "${server_log}"
    echo "server handler did not observe cooperative cancellation."
    exit 1
fi

echo "My_Mini_RPC async/coroutine TCP integration demo succeeded."
