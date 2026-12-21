#!/usr/bin/env bash
# start_af_xdp_multi.sh — 多端口/多 App AF_XDP 启动器
# 用法：./scripts/ops/start_af_xdp_multi.sh {build|start|stop|restart|status} [app_count]

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=lib/build_common.sh
source "${ROOT_DIR}/scripts/lib/build_common.sh"
BPF_SCRIPT="${ROOT_DIR}/bpf/build_bpf.sh"
ZLSERVER="${ROOT_DIR}/zig-out/bin/zlstackd"
ZLWEB="${ROOT_DIR}/../zlwebserver/zig-out/bin/zlwebserver"
ZLWEB_CONF="${ROOT_DIR}/../zlwebserver/zlwebserver.toml"
IFACE="${SUT_IFACE:-ens16f1}"
# ens18 and ens16f0 share the 192.168.2.0/24 subnet in the test host.  Do
# not let a stale hard-coded address make the route validation appear valid
# while replies leave through the management NIC.  An explicit override is
# still available for hosts with a different data-plane address.
SUT_IP="${ZLSTACK_SUT_IP:-${SUT_IP:-192.168.2.148}}"
# 发压机（控制面 SSH 与数据面回程）。MAC 仅用于 XDP 接管后固定邻居项，
# 避免内核在双网卡同网段时把回程包送错接口。
GEN1_IP="${LOADGEN1_IP:-192.168.2.31}"
GEN2_IP="${LOADGEN2_IP:-192.168.2.32}"
GEN1_MAC="${LOADGEN1_MAC:-bc:24:11:cc:8e:a8}"
GEN2_MAC="${LOADGEN2_MAC:-bc:24:11:79:53:b8}"
MGMT_IFACE="${MGMT_IFACE:-ens18}"
# optimize 只由 lib/build_common.sh 解析（env > toml > ReleaseFast）。
BUILD_OPTIMIZE_MODE="$(resolve_optimize_mode "${ROOT_DIR}")"
# Keep the multi-App launcher on the same process-level CPU topology as the
# single-App launcher. AppRuntime workers are intentionally not pinned inside
# the runtime; the launcher owns this coarse isolation boundary.
DAEMON_CPUS="${ZLSTACK_DAEMON_CPUS:-0-7}"
APP1_CPUS="${ZLSTACK_APP1_CPUS:-9-11}"
APP2_CPUS="${ZLSTACK_APP2_CPUS:-12-15}"
# Keep the service default unchanged, but allow benchmark runs to shorten the
# keep-alive drain window between samples without editing the generated config.
APP_IDLE_TIMEOUT_SECS="${ZLSTACK_APP_IDLE_TIMEOUT_SECS:-5}"
# This launcher is reserved for real AF_XDP multi-App acceptance.  Explicitly
# override inherited environment so a TAP/simulated run cannot be reported as
# an AF_XDP result.
AF_XDP_BACKEND="af_xdp"
AF_XDP_SIM="false"
# Multi-App acceptance must exercise the converged gate-on path by default.
# Keep each switch overridable for explicit compatibility/fallback runs.
RX_SPSC="${ZLSTACK_RX_SPSC:-true}"
APP_SHARD_PROTOCOL_OWNER="${ZLSTACK_APP_SHARD_PROTOCOL_OWNER:-true}"
TYPED_TX_DESCRIPTOR="${ZLSTACK_TYPED_TX_DESCRIPTOR:-true}"

usage() {
    echo "Usage: $0 {build|start|stop|restart|status} [app_count]"
    echo "  app_count: number of zlwebserver instances (default: 1, max: 16)"
    exit 1
}

APP_COUNT="${2:-1}"
if [ "$APP_COUNT" -lt 1 ] || [ "$APP_COUNT" -gt 16 ]; then
    echo "Error: app_count must be between 1 and 16"
    exit 1
fi

build_all() {
    echo "[*] Building zlstack..."
    (cd "$ROOT_DIR" && zig build -Dbackend=af_xdp -Doptimize="$BUILD_OPTIMIZE_MODE")
    echo "[*] Building zlwebserver (zlstack backend with http2+http3)..."
    (cd "$ROOT_DIR/../zlwebserver" && zig build -Doptimize="$BUILD_OPTIMIZE_MODE" -Denable-zlstack=true -Dhttp3=true -Dhttp2=true)
    echo "[*] Building BPF programs..."
    "$BPF_SCRIPT" build
    echo "[*] Build complete."
}

start_app() {
    local app_id=$1
    local port=$2
    local tls_port=$((8443 + app_id - 1))
    local quic_port=$((9443 + app_id - 1))
    if [ "${SINGLE_PORT:-1}" = "1" ]; then
        port=8080
        tls_port=8443
        quic_port=9443
    fi
    local log_file="/tmp/zlwebserver_${app_id}.log"
    local pid_file="/tmp/zlwebserver_${app_id}.pid"
    local conf_file="/tmp/zlwebserver_${app_id}.toml"
    # 默认按 App 数量对齐 worker 与可用核心（8-15 共 8 核）：
    # 单 App = 4 workers / 8-15；双 App = 各 2 workers / 8-11、12-15；
    # 四 App = 各 1 worker / 两核一组（与 max_shm_shards=4 对齐）。
    local default_workers=4
    local cpu_set="8-15"
    if (( APP_COUNT == 2 )); then
        default_workers=2
        if (( app_id == 1 )); then cpu_set="8-11"; else cpu_set="12-15"; fi
    elif (( APP_COUNT == 4 )); then
        default_workers=1
        if (( app_id == 1 )); then cpu_set="8-9";
        elif (( app_id == 2 )); then cpu_set="10-11";
        elif (( app_id == 3 )); then cpu_set="12-13";
        elif (( app_id == 4 )); then cpu_set="14-15";
        fi
    elif (( APP_COUNT > 4 )); then
        default_workers=1
    fi
    local app_cpus_env="ZLSTACK_APP_CPUS_${app_id}"
    if [[ -n "${!app_cpus_env:-}" ]]; then
        cpu_set="${!app_cpus_env}"
    elif (( APP_COUNT == 1 )) && [[ -n "${ZLSTACK_APP_CPUS:-}" ]]; then
        cpu_set="${ZLSTACK_APP_CPUS}"
    fi
    local app_workers="${ZLWEBSERVER_WORKERS:-${APP_WORKERS:-$default_workers}}"
    if ! [[ "${app_workers}" =~ ^[1-9][0-9]*$ ]]; then
        echo "[!] invalid APP_WORKERS/ZLWEBSERVER_WORKERS='${app_workers}'" >&2
        return 1
    fi

    cat > "$conf_file" <<EOF
driver = "${ZLWEBSERVER_DRIVER:-user-direct}"
workers = ${app_workers}
port = ${port}
quic_port = ${quic_port}
enable_http3 = true
quic_engine = "${ZLWEBSERVER_QUIC_ENGINE:-native}"
quic_congestion_control = "${ZLWEBSERVER_QUIC_CC:-bbr2}"
static_root = "${ROOT_DIR}/../zlwebserver/www"
worker_capacity = 32768
max_conns_per_worker = 32768

[keepalive]
idle_timeout_secs = ${APP_IDLE_TIMEOUT_SECS}
max_requests = 0

[tuning]
control_reap_budget = 8192
control_accept_budget = 1024
control_outgoing_budget = 8192
control_busy_poll_interval = 2
profile_sample_rate = 0
zero_copy_tx = false
reap_batch_size = 1024
adaptive_spin_count = 64
shm_magazine_capacity = ${SHM_MAGAZINE_CAPACITY:-512}
shm_magazine_batch_refill = ${SHM_MAGAZINE_BATCH_REFILL:-256}

[logging]
level = "warn"

[tls]
enabled = true
port = ${tls_port}
cert_file = "${ROOT_DIR}/../zlwebserver/certs/server.crt"
key_file = "${ROOT_DIR}/../zlwebserver/certs/server.key"
min_version = "tls_1_3"
cipher_suite = "mlkem768_x25519"
prefer_hardware_offload = true
EOF

    echo "[*] Starting zlwebserver app_id=${app_id} on port ${port}, tls_port ${tls_port}, quic_port ${quic_port}..."
    echo "    CPU set=${cpu_set} workers=${app_workers}"
    if [ -n "${ZLSTACK_FORCE_FALLBACK:-}" ]; then
        echo "    [A/B] ZLSTACK_FORCE_FALLBACK=${ZLSTACK_FORCE_FALLBACK}"
    fi
    (cd "${ROOT_DIR}/../zlwebserver" && {
        for fd in $(seq 3 128); do eval "exec $fd>&-" 2>/dev/null || true; done
        nohup setsid env ZLSTACK_CONFIG_FILE="${ROOT_DIR}/zlstack.toml" \
        ZLSTACK_BACKEND="${AF_XDP_BACKEND}" \
        ZLSTACK_AF_XDP_SIM="${AF_XDP_SIM}" \
        ZLSTACK_RX_SPSC="${RX_SPSC}" \
        ZLSTACK_APP_SHARD_PROTOCOL_OWNER="${APP_SHARD_PROTOCOL_OWNER}" \
        ZLSTACK_TYPED_TX_DESCRIPTOR="${TYPED_TX_DESCRIPTOR}" \
        ${ZLSTACK_FORCE_FALLBACK:+ZLSTACK_FORCE_FALLBACK="${ZLSTACK_FORCE_FALLBACK}"} \
        ZLWEBSERVER_CONFIG="$conf_file" \
        ZLWEBSERVER_PORT="$port" \
        ZLWEBSERVER_TLS_PORT="$tls_port" \
        ZLWEBSERVER_QUIC_PORT="$quic_port" \
        ZLWEBSERVER_ENABLE_HTTP3=true \
        ZLWEBSERVER_QUIC_ENGINE="${ZLWEBSERVER_QUIC_ENGINE:-native}" \
        ZLWEBSERVER_QUIC_CC="${ZLWEBSERVER_QUIC_CC:-bbr2}" \
        ZLWEBSERVER_DRIVER="${ZLWEBSERVER_DRIVER:-user-direct}" \
        ZLWEBSERVER_WORKERS="${app_workers}" \
        LD_LIBRARY_PATH="${ROOT_DIR}/zig-out/lib:${LD_LIBRARY_PATH:-}" \
        taskset -c "$cpu_set" "$ZLWEB" </dev/null > "$log_file" 2>&1 &
        local pid=$!
        disown $pid
        echo "$pid" > "$pid_file"
        echo "    PID=$pid, port=$port, tls_port=$tls_port, log=$log_file"
    })
}

start_all() {
    require_min_stack_kb 8192 || return 1
    if [ -z "${SUT_IP}" ]; then
        echo "[!] No IPv4 address is configured on ${IFACE}; refusing AF_XDP start." >&2
        return 1
    fi
    if ! ip -4 addr show dev "${IFACE}" | grep -qE "inet ${SUT_IP}/"; then
        ip -4 addr add "${SUT_IP}/24" dev "${IFACE}" 2>/dev/null || true
    fi
    if ! ip -4 addr show dev "${IFACE}" | grep -qE "inet ${SUT_IP}/"; then
        echo "[!] ${SUT_IP} is not assigned to ${IFACE}; refusing AF_XDP start." >&2
        return 1
    fi
    echo 2048 > /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages 2>/dev/null || true
    echo "[*] Configuring NIC RSS indirection table to equal 4 on ${IFACE}..."
    ethtool -X "${IFACE}" equal 4 || true
    echo "[*] Configuring NIC queues combined to 4 on ${IFACE}..."
    ethtool -L "${IFACE}" combined 4 || true
    echo "[*] Configuring NIC ring sizes rx 8192 tx 8192 on ${IFACE}..."
    ethtool -G "${IFACE}" rx 8192 tx 8192 || true
    echo "[*] Configuring 4-tuple UDP RSS flow hash on ${IFACE}..."
    ethtool -N "${IFACE}" rx-flow-hash udp4 sdfn 2>/dev/null || true
    echo "[*] Ensuring UDP GRO forwarding is off for AF_XDP frame integrity on ${IFACE}..."
    ethtool -K "${IFACE}" rx-udp-gro-forwarding off 2>/dev/null || true

    if ! ip -4 addr show dev "${IFACE}" | grep -qE "inet ${SUT_IP}/"; then
        ip -4 addr add "${SUT_IP}/24" dev "${IFACE}" 2>/dev/null || true
    fi

    # The control/SSH path uses ens18, but AF_XDP replies must leave through
    # the XDP interface.  Without explicit per-generator routes Linux may
    # select ens18 after the multi-App launcher starts, producing a healthy
    # local TX/CQ accounting view while remote HTTP requests time out.
    for remote_host in "${GEN1_IP}" "${GEN2_IP}"; do
        ip route del "${remote_host}/32" 2>/dev/null || true
        ip route replace "${remote_host}/32" dev "${IFACE}" src "${SUT_IP}"
        if [ "$remote_host" = "${GEN1_IP}" ]; then
            ip neigh replace "${GEN1_IP}" lladdr "${GEN1_MAC}" dev "${IFACE}" nud permanent
        elif [ "$remote_host" = "${GEN2_IP}" ]; then
            ip neigh replace "${GEN2_IP}" lladdr "${GEN2_MAC}" dev "${IFACE}" nud permanent
        fi
        if ! ip route get "${remote_host}" | grep -q "dev ${IFACE}.*src ${SUT_IP}"; then
            echo "[!] Data-plane route validation failed for ${remote_host}: $(ip route get "${remote_host}" 2>&1)" >&2
            return 1
        fi
        echo "[*] Data-plane route ${remote_host}: $(ip route get "${remote_host}")"
    done

    echo "[*] Loading XDP BPF on ${IFACE}..."
    "$BPF_SCRIPT" mount "$IFACE" plugin

    # The XDP mount helper may remove the data-plane address while changing
    # interface state. Restore it before installing the post-attach routes.
    if ! ip -4 addr show dev "${IFACE}" | grep -qE "inet ${SUT_IP}/"; then
        ip -4 addr add "${SUT_IP}/24" dev "${IFACE}" 2>/dev/null || true
    fi
    if ! ip -4 addr show dev "${IFACE}" | grep -qE "inet ${SUT_IP}/"; then
        echo "[!] ${SUT_IP} disappeared from ${IFACE} after XDP mount; refusing start." >&2
        return 1
    fi

    # XDP mount may restore the kernel's connected-route preference on hosts
    # where the management NIC shares the data-plane subnet.  Re-apply and
    # validate the explicit routes after attach; pre-attach validation alone
    # is not sufficient evidence for a real AF_XDP run.
    for remote_host in "${GEN1_IP}" "${GEN2_IP}"; do
        ip route del "${remote_host}/32" 2>/dev/null || true
        if ! ip route replace "${remote_host}/32" dev "${IFACE}" src "${SUT_IP}" 2>/dev/null; then
            ip route del "${remote_host}/32" dev "${MGMT_IFACE}" 2>/dev/null || true
            # Some kernels reject a device-only host route with an explicit
            # preferred source immediately after XDP attach when another NIC
            # has the same connected subnet.  An explicit on-link nexthop
            # keeps the route on IFACE and preserves the validated source.
            ip route replace "${remote_host}/32" via "${remote_host}" dev "${IFACE}" onlink src "${SUT_IP}" 2>/dev/null || {
                # Some kernels reject an explicit preferred source while the
                # interface has multiple addresses. The address check above
                # already proves SUT_IP is present; install the on-link route
                # without prefsrc and validate the selected source below.
                ip route replace "${remote_host}/32" via "${remote_host}" dev "${IFACE}" onlink
            }
        fi
        if [ "$remote_host" = "${GEN1_IP}" ]; then
            ip neigh replace "${GEN1_IP}" lladdr "${GEN1_MAC}" dev "${IFACE}" nud permanent
        elif [ "$remote_host" = "${GEN2_IP}" ]; then
            ip neigh replace "${GEN2_IP}" lladdr "${GEN2_MAC}" dev "${IFACE}" nud permanent
        fi
        if ! ip route get "${remote_host}" | grep -q "dev ${IFACE}.*src ${SUT_IP}"; then
            # A device-only route may be accepted while the kernel keeps the
            # connected management route as the selected path. Reinstall an
            # explicit on-link route whenever validation, rather than the
            # route command itself, detects that mismatch.
            ip route del "${remote_host}/32" 2>/dev/null || true
            ip route replace "${remote_host}/32" via "${remote_host}" dev "${IFACE}" onlink 2>/dev/null || {
                echo "[!] Unable to install explicit post-XDP route for ${remote_host}: $(ip route get "${remote_host}" 2>&1)" >&2
                return 1
            }
        fi
        if ! ip route get "${remote_host}" | grep -q "dev ${IFACE}.*src ${SUT_IP}"; then
            echo "[!] Post-XDP data-plane route validation failed for ${remote_host}: $(ip route get "${remote_host}" 2>&1)" >&2
            return 1
        fi
        echo "[*] Post-XDP data-plane route ${remote_host}: $(ip route get "${remote_host}")"
    done

    # VIP ARP and Routes: GEN1/GEN2 share the same MAC for their VIP addresses.
    # We must explicitly add both the permanent ARP entries and host routes so
    # TX reply packets route out via data NIC ens16f1 rather than management ens18.
    for vip in "${GEN1_IP2:-192.168.2.34}" "${GEN1_IP3:-192.168.2.35}"; do
        ip neigh replace "$vip" lladdr "${GEN1_MAC}" dev "${IFACE}" nud permanent 2>/dev/null || true
        ip route replace "${vip}/32" dev "${IFACE}" src "${SUT_IP}" 2>/dev/null || true
        echo "[*] VIP ARP & Route ${vip} -> ${GEN1_MAC} on ${IFACE} (GEN1)"
    done
    for vip in "${GEN2_IP2:-192.168.2.36}" "${GEN2_IP3:-192.168.2.37}"; do
        ip neigh replace "$vip" lladdr "${GEN2_MAC}" dev "${IFACE}" nud permanent 2>/dev/null || true
        ip route replace "${vip}/32" dev "${IFACE}" src "${SUT_IP}" 2>/dev/null || true
        echo "[*] VIP ARP & Route ${vip} -> ${GEN2_MAC} on ${IFACE} (GEN2)"
    done

    echo "[*] Aligning NIC Queue IRQs to CPU 4..7 (isolated from IO workers on CPU 0..3)..."
    for q in 0 1 2 3; do
        irq=$(cat /proc/interrupts | grep "${IFACE}-TxRx-$q" | head -n 1 | awk '{print $1}' | tr -d ':')
        if [ ! -z "$irq" ]; then
            mask=$(printf "%x" $((1 << (q + 4))))
            echo "    Mapping IRQ $irq (${IFACE}-TxRx-$q) to CPU mask $mask (CPU $((q + 4)))"
            echo "$mask" > "/proc/irq/$irq/smp_affinity"
        fi
    done

    echo "[*] Starting zlstackd (control plane)..."
    echo "[*] zlstackd CPU set=${DAEMON_CPUS}"
    nohup setsid env MALLOC_ARENA_MAX=4 ZLSTACK_CONFIG_FILE="${ROOT_DIR}/zlstack.toml" \
        ZLSTACK_DAEMON=1 \
        ZLSTACK_SHARD_CPU_BASE=4 \
        ZLSTACK_BACKEND="${AF_XDP_BACKEND}" \
        ZLSTACK_AF_XDP_SIM="${AF_XDP_SIM}" \
        ZLSTACK_RX_SPSC="${RX_SPSC}" \
        ZLSTACK_APP_SHARD_PROTOCOL_OWNER="${APP_SHARD_PROTOCOL_OWNER}" \
        ZLSTACK_TYPED_TX_DESCRIPTOR="${TYPED_TX_DESCRIPTOR}" \
        taskset -c "$DAEMON_CPUS" "$ZLSERVER" </dev/null > /tmp/zlstackd.log 2>&1 &
    ZLS_PID=$!
    disown $ZLS_PID
    echo "$ZLS_PID" > /tmp/zlstackd.pid

    for i in $(seq 1 10); do
        if [ -S /var/run/zlstack-mgmt.sock ]; then break; fi
        sleep 1
    done
    for i in $(seq 1 10); do
        if python3 -c "import socket; s=socket.socket(socket.AF_UNIX, socket.SOCK_STREAM); s.connect('/var/run/zlstack.sock'); s.close()" 2>/dev/null; then break; fi
        sleep 1
    done

    echo "[*] XDP status:"
    bpftool net list 2>/dev/null || true

    echo "[*] Starting ${APP_COUNT} zlwebserver instances..."
    for i in $(seq 1 "$APP_COUNT"); do
        port=$((8080 + i - 1))
        if [ "${SINGLE_PORT:-1}" = "1" ]; then port=8080; fi
        start_app "$i" "$port"
    done

    sleep 3
    echo "[*] App status:"
    for i in $(seq 1 "$APP_COUNT"); do
        pid_file="/tmp/zlwebserver_${i}.pid"
        log_file="/tmp/zlwebserver_${i}.log"
        port=$((8080 + i - 1))
        if [ "${SINGLE_PORT:-1}" = "1" ]; then port=8080; fi
        if [ -f "$pid_file" ] && kill -0 "$(cat "$pid_file")" 2>/dev/null; then
            echo "    App $i: PID=$(cat "$pid_file") running at http://${SUT_IP}:${port}/"
        else
            echo "    App $i: FAILED to start"
            tail -5 "$log_file" 2>/dev/null || true
        fi
    done
    echo "[*] zlstackd log: /tmp/zlstackd.log"
}

stop_all() {
    echo "[*] Stopping zlwebserver instances..."
    for pid_file in /tmp/zlwebserver_*.pid; do
        [ -f "$pid_file" ] || continue
        pid=$(cat "$pid_file" 2>/dev/null) || continue
        kill "$pid" 2>/dev/null || true
        rm -f "$pid_file"
    done
    pkill -9 zlwebserver 2>/dev/null || true
    pkill -9 zlstackd 2>/dev/null || true
    echo "[*] Unloading XDP BPF..."
    "$BPF_SCRIPT" unmount "$IFACE" 2>/dev/null || true
    echo "[*] Waiting 3s for kernel XSK binding cleanup..."
    sleep 3
    rm -f /tmp/zlwebserver_*.toml
}

status_all() {
    echo "=== zlstackd ==="
    pgrep -a zlstackd || echo "stopped"
    echo "=== zlwebserver instances ==="
    for i in $(seq 1 16); do
        pid_file="/tmp/zlwebserver_${i}.pid"
        [ -f "$pid_file" ] || continue
        pid=$(cat "$pid_file" 2>/dev/null) || continue
        if kill -0 "$pid" 2>/dev/null; then
            port=$((8080 + i - 1))
        if [ "${SINGLE_PORT:-1}" = "1" ]; then port=8080; fi
            echo "    App $i: PID=$pid port=$port"
        fi
    done
    pgrep -a zlwebserver || echo "no running instances"
    echo "=== XDP ==="
    bpftool net list 2>/dev/null || echo "no xdp"
}

CMD="${1:-help}"
case "$CMD" in
    build)  build_all ;;
    start)  start_all ;;
    stop)   stop_all ;;
    restart) stop_all; sleep 1; start_all ;;
    status) status_all ;;
    *)      usage ;;
esac
