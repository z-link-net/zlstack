#!/usr/bin/env bash
# restart_clean.sh — 清理残存进程/SHM/UDS 后重启服务
# 用法：./scripts/ops/restart_clean.sh [参数]。

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ZLSTACK_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
# shellcheck source=../lib/build_common.sh
source "${ZLSTACK_ROOT}/scripts/lib/build_common.sh"
require_min_stack_kb 8192 || exit 1

echo "[*] 停止旧进程..."
pkill -9 zlwebserver || true
pkill -9 zlstackd || true
echo "[*] 等待 4 秒供内核完成 XSK/UMEM 异步清收 (xp_release_deferred)..."
sleep 4

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ZLSTACK_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
WORKSPACE_ROOT="$(cd "$ZLSTACK_ROOT/.." && pwd)"

# 清理历史 socket / shm
rm -f /var/run/zlstack-mgmt.sock /var/run/zlstack.sock /dev/shm/zlstack_* 2>/dev/null || true

cd "$ZLSTACK_ROOT"

echo "[*] 启动 zlstackd (ReleaseFast)..."
export ZLSTACK_CONFIG_FILE="${ZLSTACK_ROOT}/zlstack.toml"
export ZLSTACK_DAEMON=1
export ZLSTACK_BACKEND=af_xdp
export ZLSTACK_AF_XDP_SIM=false
export ZLSTACK_RX_SPSC=true
export ZLSTACK_APP_SHARD_PROTOCOL_OWNER=true
export ZLSTACK_TYPED_TX_DESCRIPTOR=true
export ZLSTACK_ADAPTIVE_POLL_WAKE="${ZLSTACK_ADAPTIVE_POLL_WAKE:-1}"
echo "ZLSTACK_ADAPTIVE_POLL_WAKE: ${ZLSTACK_ADAPTIVE_POLL_WAKE}"
export ZLSTACK_TCP_ENABLE_DELAYED_ACK="${ZLSTACK_TCP_ENABLE_DELAYED_ACK:-1}"
echo "ZLSTACK_TCP_ENABLE_DELAYED_ACK: ${ZLSTACK_TCP_ENABLE_DELAYED_ACK}"

nohup taskset -c 1-7 ./zig-out/bin/zlstackd > /tmp/zlstackd_run.log 2>&1 &
DAEMON_PID=$!
echo "zlstackd PID: $DAEMON_PID"

# 等待 UDS 就绪
for i in {1..30}; do
    if [[ -S /var/run/zlstack-mgmt.sock || -S /var/run/zlstack.sock ]]; then
        break
    fi
    sleep 0.2
done

echo "[*] 启动 zlwebserver (ReleaseFast, user-direct)..."
export ZLWEBSERVER_CONFIG="${WORKSPACE_ROOT}/zlwebserver/zlwebserver.toml"
export ZLWEBSERVER_DRIVER=user-direct
export ZLWEBSERVER_PORT=8080
export ZLWEBSERVER_IDLE_TIMEOUT_SECS=60
export ZLWEBSERVER_MAX_CONNS_PER_WORKER=65536
export ZLWEBSERVER_WORKERS=4
export ZLWEBSERVER_ZERO_COPY_TX="${ZLWEBSERVER_ZERO_COPY_TX:-0}"
echo "ZLWEBSERVER_ZERO_COPY_TX: ${ZLWEBSERVER_ZERO_COPY_TX}"

(cd "${WORKSPACE_ROOT}/zlwebserver" && nohup taskset -c 8-15 "${WORKSPACE_ROOT}/zlwebserver/zig-out/bin/zlwebserver" > /tmp/zlwebserver_run.log 2>&1 &)
sleep 1
WEB_PID=$(pgrep -f "${WORKSPACE_ROOT}/zlwebserver/zig-out/bin/zlwebserver" | tail -1 || true)
echo "zlwebserver PID: $WEB_PID"

echo "[*] 等待服务完全就绪 (HTTP 200)..."
for i in {1..30}; do
    if curl -s -m 1 "${SUT_URL:-http://192.168.2.148:8080}/" | grep -q "Hello"; then
        echo "[*] 服务就绪验证通过 (HTTP 200)"
        break
    fi
    sleep 0.5
done
echo "服务启动完成。"
echo "服务启动完成。"
