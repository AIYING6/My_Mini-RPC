#!/usr/bin/env bash
set -euo pipefail

server_path="${1:-build/debug/bin/mmrpc_rpc_frame_echo_server}"
client_path="${2:-build/debug/bin/mmrpc_rpc_frame_echo_client}"
port="${3:-18890}"

if [[ ! -x "${server_path}" ]]; then
    echo "RPC frame server binary not found or not executable: ${server_path}"
    echo "Build first: cmake --preset debug && cmake --build --preset debug"
    exit 1
fi
if [[ ! -x "${client_path}" ]]; then
    echo "RPC frame client binary not found or not executable: ${client_path}"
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
    if grep -q "RPC frame echo server started" "${server_log}"; then
        break
    fi
    if ! kill -0 "${server_pid}" >/dev/null 2>&1; then
        cat "${server_log}"
        echo "RPC frame server failed to start."
        exit 1
    fi
    sleep 0.05
done

client_output="$("${client_path}" 127.0.0.1 "${port}")"
echo "${client_output}"

if [[ "${client_output}" != *"received 3 responses"* ]]; then
    cat "${server_log}"
    echo "RPC frame TCP integration test failed."
    exit 1
fi

echo "RPC frame TCP integration demo succeeded."
