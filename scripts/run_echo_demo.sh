#!/usr/bin/env bash
set -euo pipefail

server_path="${1:-build/debug/bin/mmrpc_echo_server}"
client_path="${2:-build/debug/bin/mmrpc_echo_client}"
port="${3:-18888}"
message="${4:-hello mmrpc}"

if [[ ! -x "${server_path}" ]]; then
    echo "Server executable not found: ${server_path}"
    echo "Build it first from the repository root: cmake --preset debug && cmake --build --preset debug"
    exit 1
fi

if [[ ! -x "${client_path}" ]]; then
    echo "Client executable not found: ${client_path}"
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

for _ in $(seq 1 50); do
    if grep -q "echo server started" "${server_log}"; then
        break
    fi
    if ! kill -0 "${server_pid}" >/dev/null 2>&1; then
        cat "${server_log}"
        echo "Echo server failed to start."
        exit 1
    fi
    sleep 0.05
done

client_output="$("${client_path}" 127.0.0.1 "${port}" "${message}")"
echo "${client_output}"

if [[ "${client_output}" != *"${message}"* ]]; then
    echo "Echo integration test failed: the client did not receive the original message."
    exit 1
fi

echo "Echo demo passed."
