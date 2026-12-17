#!/usr/bin/env bash
set -euo pipefail

server_path="${1:-build/debug/bin/mmrpc_rpc_server}"
client_path="${2:-build/debug/bin/mmrpc_rpc_reconnect_client}"
port="${3:-18897}"

for path in "${server_path}" "${client_path}"; do
    if [[ ! -x "${path}" ]]; then
        echo "binary not found or not executable: ${path}"
        exit 1
    fi
done

server_log="$(mktemp)"
client_log="$(mktemp)"
server_pid=""
client_pid=""
cleanup() {
    if [[ -n "${client_pid}" ]]; then
        kill "${client_pid}" >/dev/null 2>&1 || true
        wait "${client_pid}" >/dev/null 2>&1 || true
    fi
    if [[ -n "${server_pid}" ]]; then
        kill -INT "${server_pid}" >/dev/null 2>&1 || true
        wait "${server_pid}" >/dev/null 2>&1 || true
    fi
    rm -f "${server_log}" "${client_log}"
}
trap cleanup EXIT

start_server() {
    : >"${server_log}"
    "${server_path}" "${port}" >"${server_log}" 2>&1 &
    server_pid=$!
    for _ in $(seq 1 100); do
        if grep -q "My_Mini_RPC example server started" "${server_log}"; then
            return 0
        fi
        if ! kill -0 "${server_pid}" >/dev/null 2>&1; then
            cat "${server_log}"
            return 1
        fi
        sleep 0.05
    done
    echo "timed out waiting for the RPC server to start."
    return 1
}

start_server
"${client_path}" 127.0.0.1 "${port}" >"${client_log}" 2>&1 &
client_pid=$!

for _ in $(seq 1 120); do
    if grep -q "FIRST_CALL_OK" "${client_log}"; then
        break
    fi
    if ! kill -0 "${client_pid}" >/dev/null 2>&1; then
        cat "${client_log}"
        exit 1
    fi
    sleep 0.05
done

kill -INT "${server_pid}" >/dev/null 2>&1 || true
wait "${server_pid}" >/dev/null 2>&1 || true
server_pid=""

for _ in $(seq 1 100); do
    if grep -q "DISCONNECTED_OBSERVED" "${client_log}"; then
        break
    fi
    if ! kill -0 "${client_pid}" >/dev/null 2>&1; then
        cat "${client_log}"
        exit 1
    fi
    sleep 0.05
done

sleep 0.15
start_server

wait "${client_pid}"
client_pid=""
cat "${client_log}"
if ! grep -q "RECONNECTED_CALL_OK" "${client_log}"; then
    cat "${server_log}"
    echo "reconnect integration demo failed."
    exit 1
fi

echo "My_Mini_RPC disconnect/backoff/reconnect integration demo succeeded."
