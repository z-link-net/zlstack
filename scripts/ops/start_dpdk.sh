#!/usr/bin/env bash
# start_dpdk.sh — DPDK 后端启动入口（支持原生 PMD 模式与 vdev 模式）
# 用法：./scripts/ops/start_dpdk.sh {start [app_count]|stop|restart [app_count]|status|test} [--pmd|--vdev]

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=lib/build_common.sh
source "${ROOT_DIR}/scripts/lib/build_common.sh"
ZLSERVER="${ROOT_DIR}/zig-out/bin/zlstackd"
ZLWEB="${ROOT_DIR}/../zlwebserver/zig-out/bin/zlwebserver"
ZLWEB_CONF="${ZLWEBSERVER_CONFIG:-${ROOT_DIR}/../zlwebserver/zlwebserver.toml}"
IFACE="${SUT_IFACE:-ens16f1}"
PCI_ADDR="${DPDK_PCI_ADDR:-0000:00:10.1}"
MGMT_IFACE="${MGMT_IFACE:-ens18}"
MGMT_IP="${MGMT_IP:-192.168.2.149}"
MGMT_GATEWAY="${MGMT_GATEWAY:-192.168.2.21}"
MGMT_SUBNET="${MGMT_SUBNET:-192.168.2.0/24}"
MGMT_ROUTE_TABLE="${MGMT_ROUTE_TABLE:-149}"
SUT_IP="${SUT_IP:-192.168.2.148}"
LOADGEN1_IP="${LOADGEN1_IP:-192.168.2.31}"
LOADGEN2_IP="${LOADGEN2_IP:-192.168.2.32}"

# 模式选择：默认为 pmd 物理原生驱动模式，也可指定 vdev
DPDK_MODE="${DPDK_MODE:-pmd}"
for arg in "$@"; do
    if [[ "$arg" == "--pmd" ]]; then DPDK_MODE="pmd"; fi
    if [[ "$arg" == "--vdev" ]]; then DPDK_MODE="vdev"; fi
done

stop_all() {
    echo "[*] 正在停止旧服务 (zlwebserver, zlstackd)..."
    pkill -9 -x zlwebserver 2>/dev/null || true
    pkill -9 -x zlstackd 2>/dev/null || true
    sleep 1
    # A failed signal or failed process discovery must not be followed by
    # global network, socket, BPF, or hugepage cleanup.
    local name probe_rc
    for name in zlstackd zlwebserver; do
        if pgrep -x "$name" >/dev/null 2>&1; then
            echo "[!] ${name} is still running; refusing resource cleanup" >&2
            return 1
        else
            probe_rc=$?
            if (( probe_rc != 1 )); then
                echo "[!] cannot check ${name} (pgrep exit ${probe_rc}); refusing resource cleanup" >&2
                return 1
            fi
        fi
    done
    iptables -D INPUT -i "${IFACE}" -p tcp --dport 8080:8089 -j DROP 2>/dev/null || true
    iptables -D INPUT -i "${IFACE}" -p tcp --dport 8443:8452 -j DROP 2>/dev/null || true
    iptables -D INPUT -i "${IFACE}" -p tcp --dport 8080 -j DROP 2>/dev/null || true
    iptables -D INPUT -i "${IFACE}" -p tcp --dport 8443 -j DROP 2>/dev/null || true
    iptables -D INPUT -i "${IFACE}" -p udp --dport 8443:8452 -j DROP 2>/dev/null || true
    iptables -D INPUT -i "${IFACE}" -p udp --dport 9443:9452 -j DROP 2>/dev/null || true
    rm -f /var/run/zlstack.sock /var/run/zlstack-mgmt.sock /tmp/zlstackd.pid /tmp/zlwebserver_*.pid
    # Pool paths have per-registration ownership; do not remove them by glob.

    # 如果网卡此前被绑定至 vfio-pci，且当前需要还原会内核 ixgbe 驱动
    if dpdk-devbind.py --status 2>/dev/null | grep -E "${PCI_ADDR}.*drv=vfio-pci" >/dev/null; then
        echo "[*] 将网卡 ${PCI_ADDR} 从 vfio-pci 恢复回内核 ixgbe 驱动..."
        dpdk-devbind.py --bind=ixgbe "${PCI_ADDR}" 2>/dev/null || true
        sleep 1
        ip link set dev "${IFACE}" up 2>/dev/null || true
        ip addr add "${SUT_IP}/24" dev "${IFACE}" 2>/dev/null || true
    fi
    echo "[*] 旧服务已停止并清理。"
}

start_all() {
    local app_count="${1:-4}"
    require_min_stack_kb 8192 || return 1
    # Starting must not terminate unrelated processes. Refuse if a daemon or
    # application is already running, or if process discovery failed.
    local name probe_rc
    for name in zlstackd zlwebserver; do
        if pgrep -x "$name" >/dev/null 2>&1; then
            echo "[!] ${name} already running; refusing global cleanup" >&2
            return 1
        else
            probe_rc=$?
            if (( probe_rc != 1 )); then
                echo "[!] cannot check for ${name} (pgrep exit ${probe_rc})" >&2
                return 1
            fi
        fi
    done

    echo "[*] 配置控制面 SSH 路由隔离保护 (ens18)..."
    ip rule del from "${MGMT_IP}/32" table "${MGMT_ROUTE_TABLE}" 2>/dev/null || true
    ip route flush table "${MGMT_ROUTE_TABLE}" 2>/dev/null || true
    ip route replace table "${MGMT_ROUTE_TABLE}" "${MGMT_IP}/32" dev "${MGMT_IFACE}" src "${MGMT_IP}"
    ip route replace table "${MGMT_ROUTE_TABLE}" "${MGMT_SUBNET}" dev "${MGMT_IFACE}" src "${MGMT_IP}"
    ip route replace table "${MGMT_ROUTE_TABLE}" default via "${MGMT_GATEWAY}" dev "${MGMT_IFACE}"
    ip rule add pref 100 from "${MGMT_IP}/32" table "${MGMT_ROUTE_TABLE}"

    echo "[*] 检查并配置大页内存 (4096 x 2MB)..."
    echo 4096 > /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages 2>/dev/null || true

    local dpdk_port_name="0"
    local use_vdev_val="0"

    if [[ "$DPDK_MODE" == "pmd" ]]; then
        echo "[*] 准备 DPDK 原生硬件 PMD 模式 (net_ixgbe)..."
        modprobe vfio-pci 2>/dev/null || true
        echo 1 > /sys/module/vfio/parameters/enable_unsafe_noiommu_mode 2>/dev/null || true
        ip link set dev "${IFACE}" xdp off 2>/dev/null || true
        ip link set dev "${IFACE}" down 2>/dev/null || true
        echo "[*] 绑定物理网卡 ${PCI_ADDR} 到 vfio-pci..."
        dpdk-devbind.py --bind=vfio-pci "${PCI_ADDR}"
        dpdk_port_name="${PCI_ADDR}"
        use_vdev_val="0"
    else
        echo "[*] 准备 DPDK 虚拟设备模式 (net_af_packet)..."
        ip link set dev "${IFACE}" xdp off 2>/dev/null || true
        iptables -I INPUT -i "${IFACE}" -p tcp --dport 8080:8089 -j DROP
        iptables -I INPUT -i "${IFACE}" -p tcp --dport 8443:8452 -j DROP
        iptables -I INPUT -i "${IFACE}" -p udp --dport 8443:8452 -j DROP
        iptables -I INPUT -i "${IFACE}" -p udp --dport 9443:9452 -j DROP
        dpdk_port_name="net_af_packet0"
        use_vdev_val="1"
    fi

    echo "[*] 正在启动 DPDK 模式 zlstackd (MODE=${DPDK_MODE}, PORT=${dpdk_port_name})..."
    local default_shards=$(( ${DPDK_QUEUES:-4} / app_count ))
    (( default_shards < 1 )) && default_shards=1
    (( default_shards > 16 )) && default_shards=16
    local configured_shards="${ZLSTACK_APP_SHARD_COUNT:-$default_shards}"
    local daemon_env=(
        "ZLSTACK_CONFIG_FILE=${ROOT_DIR}/zlstack.toml"
        "ZLSTACK_DAEMON=1"
        "ZLSTACK_BACKEND=dpdk"
        "DPDK_INTERFACE=${IFACE}"
        "DPDK_PORT=${dpdk_port_name}"
        "DPDK_USE_VDEV=${use_vdev_val}"
        "DPDK_QUEUES=${DPDK_QUEUES:-4}"
        "ZLSTACK_RX_SPSC=true"
        "ZLSTACK_APP_SHARD_PROTOCOL_OWNER=true"
        "ZLSTACK_TYPED_TX_DESCRIPTOR=true"
        "ZLSTACK_TCP_ENABLE_DELAYED_ACK=1"
        "ZLSTACK_TCP_DEFER_PURE_ACK=${ZLSTACK_TCP_DEFER_PURE_ACK:-1}"
        "ZLSTACK_APP_SHARD_COUNT=${configured_shards}"
        "LD_LIBRARY_PATH=${ROOT_DIR}/zig-out/lib:/usr/local/lib/x86_64-linux-gnu:${LD_LIBRARY_PATH:-}"
    )

    nohup setsid env "${daemon_env[@]}" taskset -c "${DPDK_DAEMON_CPUS:-1-7}" "$ZLSERVER" </dev/null >/tmp/zlstackd.log 2>&1 &
    echo $! > /tmp/zlstackd.pid

    echo "[*] 等待 zlstackd IPC socket (/var/run/zlstack.sock)..."
    local ok=false
    for i in $(seq 1 20); do
        if [[ -S /var/run/zlstack.sock ]]; then
            ok=true
            break
        fi
        sleep 0.5
    done

    if ! $ok; then
        echo "[!] zlstackd 启动超时未创建 UDS socket"
        tail -40 /tmp/zlstackd.log
        return 1
    fi
    echo "[*] zlstackd (DPDK-${DPDK_MODE}) 运行正常！PID=$(cat /tmp/zlstackd.pid)"

    echo "[*] 正在启动 ${app_count} 个 zlwebserver App 实例..."
    for app_idx in $(seq 1 "$app_count"); do
        local app_cpu_set="8-9"
        # 默认 worker 数与 App shard/subring 数对齐；动态子环表支持最多 16 个。
        local app_workers="${APP_WORKERS:-$configured_shards}"
        if (( app_count == 1 )); then
            app_cpu_set="${DPDK_APP_CPUS:-8-15}"
        elif (( app_idx == 1 )); then app_cpu_set="8-9";
        elif (( app_idx == 2 )); then app_cpu_set="10-11";
        elif (( app_idx == 3 )); then app_cpu_set="12-13";
        elif (( app_idx == 4 )); then app_cpu_set="14-15";
        fi

        local app_port=$((8080 + app_idx - 1))
        local app_tls_port=$((8443 + app_idx - 1))
        local app_quic_port=$((9443 + app_idx - 1))
        local app_env=(
            "MALLOC_ARENA_MAX=4"
            "ZLSTACK_CONFIG_FILE=${ROOT_DIR}/zlstack.toml"
            "ZLSTACK_BACKEND=dpdk"
            "ZLWEBSERVER_CONFIG=${ZLWEB_CONF}"
            "ZLWEBSERVER_DRIVER=user-direct"
            "ZLWEBSERVER_PORT=${app_port}"
            "ZLWEBSERVER_TLS_PORT=${app_tls_port}"
            "ZLWEBSERVER_QUIC_PORT=${app_quic_port}"
            "ZLWEBSERVER_ENABLE_HTTP3=true"
            "ZLWEBSERVER_IDLE_TIMEOUT_SECS=10"
            "ZLWEBSERVER_MAX_CONNS_PER_WORKER=65536"
            "ZLWEBSERVER_WORKERS=${app_workers}"
            "ZLSTACK_RX_SPSC=true"
            "ZLSTACK_APP_SHARD_PROTOCOL_OWNER=true"
            "ZLSTACK_TYPED_TX_DESCRIPTOR=true"
            "ZLSTACK_TCP_ENABLE_DELAYED_ACK=1"
            "ZLSTACK_TCP_DEFER_PURE_ACK=${ZLSTACK_TCP_DEFER_PURE_ACK:-1}"
            "LD_LIBRARY_PATH=${ROOT_DIR}/zig-out/lib:/usr/local/lib/x86_64-linux-gnu:${LD_LIBRARY_PATH:-}"
        )

        echo "[*] 启动 App ${app_idx} (绑定 CPU ${app_cpu_set})..."
        (cd "${ROOT_DIR}/../zlwebserver" && nohup setsid env "${app_env[@]}" taskset -c "${app_cpu_set}" "$ZLWEB" </dev/null >"/tmp/zlwebserver_${app_idx}.log" 2>&1 & echo $! > "/tmp/zlwebserver_${app_idx}.pid")
        if (( app_idx == 1 )); then
            cp -f "/tmp/zlwebserver_1.pid" /tmp/zlwebserver.pid
        fi
    done

    sleep 2
    local running_count=$(pgrep -c -x zlwebserver || echo 0)
    if (( running_count >= app_count )); then
        echo "[*] 全部 ${app_count} 个 zlwebserver App 实例启动成功！"
    else
        echo "[!] 部分 zlwebserver 启动失败，当前运行数: ${running_count}"
        tail -40 /tmp/zlwebserver_1.log
        return 1
    fi
}

test_curl() {
    echo "[*] 从远程发压机执行 curl 访问测试..."
    for host in "${LOADGEN1_IP}" "${LOADGEN2_IP}"; do
        echo "  [${host}] -> http://${SUT_IP}:8080/ :"
        ssh -b "${MGMT_IP}" -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes "root@${host}" \
            "curl -sS -i --connect-timeout 3 --max-time 5 http://${SUT_IP}:8080/" || true
    done
}

status_all() {
    echo "=== zlstackd ==="
    pgrep -a zlstackd || echo "zlstackd 未运行"
    echo "=== zlwebserver ==="
    pgrep -a zlwebserver || echo "zlwebserver 未运行"
    echo "=== DPDK 网卡绑定状态 ==="
    dpdk-devbind.py --status 2>/dev/null | grep -A 2 -E "using DPDK|using kernel" || true
}

case "${1:-}" in
    start)
        start_all "${2:-4}"
        ;;
    stop)
        stop_all
        ;;
    restart)
        stop_all
        start_all "${2:-4}"
        ;;
    status)
        status_all
        ;;
    test)
        test_curl
        ;;
    *)
        echo "用法: $0 {start|stop|restart|status|test} [app_count] [--pmd|--vdev]"
        exit 1
        ;;
esac
