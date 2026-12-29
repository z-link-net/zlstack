#!/usr/bin/env bash
# start_af_xdp.sh — AF_XDP 生产级启停主入口
# 用法：./scripts/ops/start_af_xdp.sh {build|start [app_count]|stop|restart [app_count]|status|bench}
# AF_XDP_RSS_MODE=check verifies RSS against daemon XSKs after bind, then runs a
# short warmup (GEN1_IP) and asserts per-queue traffic coverage:
#   AF_XDP_RSS_MAX_DEVIATION_PCT (default 35) / AF_XDP_RSS_MIN_HITS (default 1000).
# AF_XDP_RSS_MODE=udp4 applies equal queues and four-tuple UDPv4 hashing; stop restores the saved settings. Default off.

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

# 环境变量动态解耦（优先加载外部指定或默认 benchmark.env 文件）
BENCHMARK_ENV_FILE="${BENCHMARK_ENV_FILE:-${ROOT_DIR}/scripts/benchmark.env}"
if [[ -f "${BENCHMARK_ENV_FILE}" ]]; then
    # shellcheck disable=SC1090
    source "${BENCHMARK_ENV_FILE}"
fi

BPF_SCRIPT="${ROOT_DIR}/bpf/build_bpf.sh"
ZLSERVER="${ROOT_DIR}/zig-out/bin/zlstackd"
ZLWEB="${ROOT_DIR}/../zlwebserver/zig-out/bin/zlwebserver"
ZLWEB_CONF="${ZLWEBSERVER_CONFIG:-${ROOT_DIR}/../zlwebserver/zlwebserver.toml}"
IFACE="${SUT_IFACE:-ens16f1}"
MGMT_IFACE="${MGMT_IFACE:-ens18}"
MGMT_IP="${SSH_BIND_IP:-192.168.2.149}"
MGMT_GATEWAY="${MGMT_GATEWAY:-192.168.2.21}"
MGMT_ROUTE_TABLE="${MGMT_ROUTE_TABLE:-149}"
SUT_IP="${SUT_IP:-192.168.2.148}"
# Keep benchmark/repro builds configurable without forcing ReleaseFast.  The
# bottleneck workflow uses Debug by default; callers may opt into another Zig
# mode explicitly via ZLSTACK_OPTIMIZE.
CFG_DAEMON_CPUS=""
CFG_APP_CPUS=""
if [[ -f "${ROOT_DIR}/zlstack.toml" ]]; then
    CFG_DAEMON_CPUS=$(awk -F'=' '/^[[:space:]]*daemon_cpus[[:space:]]*=/{gsub(/[[:space:]"\x27]/,"",$2); print $2}' "${ROOT_DIR}/zlstack.toml" | head -n1)
    CFG_APP_CPUS=$(awk -F'=' '/^[[:space:]]*app_cpus[[:space:]]*=/{gsub(/[[:space:]"\x27]/,"",$2); print $2}' "${ROOT_DIR}/zlstack.toml" | head -n1)
fi
# optimize 只由 lib/build_common.sh 解析（env > toml > ReleaseFast）。
BUILD_OPTIMIZE="$(resolve_optimize_mode "${ROOT_DIR}")"
AF_XDP_BACKEND="af_xdp"
AF_XDP_SIM="false"
RX_SPSC="${ZLSTACK_RX_SPSC:-true}"
APP_SHARD_PROTOCOL_OWNER="${ZLSTACK_APP_SHARD_PROTOCOL_OWNER:-true}"
TYPED_TX_DESCRIPTOR="${ZLSTACK_TYPED_TX_DESCRIPTOR:-true}"
DAEMON_CPUS="${ZLSTACK_DAEMON_CPUS:-${CFG_DAEMON_CPUS:-1-7}}"
APP_CPUS="${ZLSTACK_APP_CPUS:-${CFG_APP_CPUS:-8-15}}"
# Optional per-App affinity for the multi-App field.  A separate CPU set per
# process keeps Debug App workers away from QueueOwner/processing workers and
# prevents one App's worker pool from perturbing the other App's cadence.
# Example: ZLSTACK_APP_CPUS_1=9-11 ZLSTACK_APP_CPUS_2=12-15.

usage() {
    echo "Usage: $0 {build|start [app_count]|stop|restart [app_count]|status|bench}"
    exit 1
}

build_all() {
    echo "[*] Building zlstack..."
    (cd "$ROOT_DIR" && zig build -Dbackend=af_xdp -Doptimize="$BUILD_OPTIMIZE")
    echo "[*] Building zlwebserver (zlstack backend with http3)..."
    (cd "$ROOT_DIR/../zlwebserver" && zig build -Doptimize="$BUILD_OPTIMIZE" -Denable-zlstack=true -Dhttp3=true -Dhttp2=true)
    echo "[*] Building BPF programs..."
    "$BPF_SCRIPT" build
    echo "[*] Build complete."
}

start_all() {
    local app_count="${1:-1}"
    if ! [[ "$app_count" =~ ^[1-9][0-9]*$ ]] || (( app_count > 16 )); then
        echo "[!] app_count must be an integer in 1..16" >&2
        return 2
    fi
    require_min_stack_kb 8192 || return 1
    # Refuse before touching routes, interfaces, BPF, or hugepages.
    if pgrep -x zlstackd >/dev/null 2>&1; then
        echo "[!] zlstackd already running; refusing to change network state" >&2
        return 1
    else
        local probe_rc=$?
        if (( probe_rc != 1 )); then
            echo "[!] cannot check for a running zlstackd (pgrep exit ${probe_rc})" >&2
            return 1
        fi
    fi
    local rss_mode="${AF_XDP_RSS_MODE:-off}" rss_base rss_count
    rss_saved=0
    rss_mounted=0
    rss_children=()
    case "$rss_mode" in
        off) ;;
        check|udp4)
            if ! bpftool -j net show dev "$IFACE" | python3 -c 'import json, sys; sys.exit(any(row["xdp"] for row in json.load(sys.stdin)))'; then
                echo "existing XDP attachment or device inspection failed on $IFACE" >&2
                return 2
            fi
            read -r rss_base rss_count < <(python3 - "$ROOT_DIR/zlstack.toml" <<'PYRSS'
import os
import sys
import tomllib

with open(sys.argv[1], "rb") as source:
    config = tomllib.load(source).get("af_xdp", {})
print(int(os.getenv("ZLSTACK_AF_XDP_QUEUE", config.get("queue", 0))),
      int(os.getenv("ZLSTACK_AF_XDP_QUEUE_COUNT", config.get("queue_count", 1))))
PYRSS
            )
            if (( rss_base < 0 || rss_count < 1 || rss_base + rss_count > 64 )) ||
               [[ "$rss_mode" == udp4 && "$rss_base" != 0 ]]; then
                echo "unsupported AF_XDP RSS queue range: base=$rss_base count=$rss_count" >&2
                return 2
            fi
            if [[ "$rss_mode" == udp4 ]]; then
                python3 "$ROOT_DIR/scripts/lib/afxdp_rss.py" save "$IFACE"
                rss_saved=1
            fi
            trap 'if (( ${#rss_children[@]} )); then
                      kill -KILL "${rss_children[@]}" 2>/dev/null || true
                      wait "${rss_children[@]}" 2>/dev/null || true
                  fi
                  if (( rss_mounted )); then "$BPF_SCRIPT" unmount "$IFACE" || true; fi
                  if (( rss_saved )); then python3 "$ROOT_DIR/scripts/lib/afxdp_rss.py" restore "$IFACE"; fi' EXIT
            trap 'exit 130' INT
            trap 'exit 143' TERM
            trap 'exit 129' HUP
            ;;
        *) echo "invalid AF_XDP_RSS_MODE: $rss_mode" >&2; return 2 ;;
    esac
    # Keep control-plane SSH on the management NIC. The data-plane host routes
    # below intentionally send the same remote addresses via the AF_XDP NIC.
    ip rule del from "${MGMT_IP}/32" table "${MGMT_ROUTE_TABLE}" 2>/dev/null || true
    ip route flush table "${MGMT_ROUTE_TABLE}" 2>/dev/null || true
    ip route replace table "${MGMT_ROUTE_TABLE}" "${MGMT_IP}/32" dev "${MGMT_IFACE}" src "${MGMT_IP}"
    ip route replace table "${MGMT_ROUTE_TABLE}" ${NET_192_168_2_0:-192.168.2.0}/24 dev "${MGMT_IFACE}" src "${MGMT_IP}"
    ip route replace table "${MGMT_ROUTE_TABLE}" default via "${MGMT_GATEWAY}" dev "${MGMT_IFACE}"
    ip rule add pref 100 from "${MGMT_IP}/32" table "${MGMT_ROUTE_TABLE}"

    # Pin management NIC (virtio2 / ens18) IRQs to CPU 0 to protect SSH / control plane
    echo "[*] Pinning management NIC IRQs to CPU 0..."
    for irq in $(grep virtio2 /proc/interrupts | awk '{print $1}' | tr -d ':'); do
        echo 1 > "/proc/irq/$irq/smp_affinity" 2>/dev/null || true
    done

    # 彻底隔离控制面与数据面 IPv6：
    # 禁用 ens16f0 (测试网卡) 的内核 IPv6 栈（用户态协议栈自管理 IPv6），
    # 避免 SLAAC 地址被内核选为公网/IDE 的源地址；
    # 确保 ens18 (管理网卡) 拥有稳定合法的 IPv6 地址，避免网卡复位时引发 "use of closed network connection" 断网。
    # 注意：禁用内核 IPv6 不影响用户态 zlstack 的 IPv6 双栈功能 —— XDP 程序在
    # 链路层直接处理 0x86DD (IPv6) 报文并重定向到 XSK，完全绕过内核 IPv6 栈。
    # 若需启用内核 IPv6（调试用途），设置 ZLSTACK_KEEP_KERNEL_IPV6=1。
    if [[ "${ZLSTACK_KEEP_KERNEL_IPV6:-0}" != "1" ]]; then
        sysctl -w net.ipv6.conf."${IFACE}".disable_ipv6=1 >/dev/null 2>&1 || true
    fi
    ip -6 addr add dc00:101:101:0:be24:11ff:fe98:8830/64 dev "${MGMT_IFACE}" nodad 2>/dev/null || true

    # 抗网络风暴与高并发系统级调优
    echo "[*] Applying network stack tuning for high-concurrency burst..."
    sysctl -w net.core.netdev_max_backlog=65536 >/dev/null 2>&1 || true
    sysctl -w net.core.rmem_max=67108864 >/dev/null 2>&1 || true
    sysctl -w net.core.wmem_max=67108864 >/dev/null 2>&1 || true
    sysctl -w net.core.rmem_default=2097152 >/dev/null 2>&1 || true
    sysctl -w net.core.wmem_default=2097152 >/dev/null 2>&1 || true
    sysctl -w net.core.netdev_budget=1200 >/dev/null 2>&1 || true
    sysctl -w net.core.netdev_budget_usecs=8000 >/dev/null 2>&1 || true
    sysctl -w net.ipv4.tcp_rmem="4096 87380 33554432" >/dev/null 2>&1 || true
    sysctl -w net.ipv4.tcp_wmem="4096 65536 33554432" >/dev/null 2>&1 || true

    # 禁用硬件流控（PAUSE 帧），避免高突发时网卡发送 4.6万+ 次 XOFF 造成链路冻结和重传风暴
    echo "[*] Disabling hardware flow control (PAUSE frames) on ${IFACE}..."
    ethtool -A "${IFACE}" autoneg off rx off tx off 2>/dev/null || true

    echo "[*] Allocating 768 hugepages (1.5GB) for UMEM and SHM pools..."
    echo 768 > /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages 2>/dev/null || true
    local q_count=4 dpdk_q=0
    if [[ -f "${ROOT_DIR}/zlstack.toml" ]]; then
        # 只读取 [af_xdp].queue_count（运行时真实生效值）；[dpdk] 段仅供 DPDK 后端。
        read -r q_count dpdk_q < <(python3 - "${ROOT_DIR}/zlstack.toml" <<'PYQ'
import sys, tomllib
with open(sys.argv[1], "rb") as f:
    cfg = tomllib.load(f)
print(int(cfg.get("af_xdp", {}).get("queue_count", 4)),
      int(cfg.get("dpdk", {}).get("queue_count", 0)))
PYQ
        )
    fi
    q_count="${q_count:-4}"
    if [[ "$rss_mode" != off ]]; then q_count=$rss_count; fi
    if [[ "$rss_mode" == "off" && "$dpdk_q" != "$q_count" ]]; then
        echo "[!] [dpdk].queue_count=${dpdk_q} differs from [af_xdp].queue_count=${q_count}; AF_XDP runtime uses [af_xdp]" >&2
    fi
    # 默认按 App 数分配协议分片：app_shard_count = queue_count / app_count
    # （上限 16，对应 contract max_shm_shards；池按需分配动态子环表）。
    # 单 App/4 队列默认 4 shards，可由 ZLSTACK_APP_SHARD_COUNT 显式覆盖到 8+
    # 以支持 8 个 zlwebserver worker 各自拥有独立 RX/UDP 子环。
    if [[ -z "${ZLSTACK_APP_SHARD_COUNT:-}" ]]; then
        local default_shards=$(( q_count / app_count ))
        (( default_shards < 1 )) && default_shards=1
        (( default_shards > 16 )) && default_shards=16
        export ZLSTACK_APP_SHARD_COUNT=$default_shards
    fi
    # Keep the original channel capacity available for RSS rollback.
    if [[ "$rss_mode" != udp4 ]]; then
        # ixgbe 拒绝将 combined 降到小于 indirection table 已引用队列数的值
        # （例如重启后默认 16 队列时降到 4 会报 "channel counts are too low"）。
        # 先收敛 indirection table，再调整 combined 队列数。
        if ! ethtool -X "${IFACE}" equal "${q_count}" >/dev/null 2>&1; then
            echo "[!] failed to pre-shrink NIC RSS indirection table to ${q_count} on ${IFACE}" >&2
            return 1
        fi
        echo "[*] Configuring NIC queues combined to ${q_count} on ${IFACE}..."
        if ! ethtool -L "${IFACE}" combined "${q_count}"; then
            echo "[!] failed to set NIC combined queues to ${q_count} on ${IFACE}" >&2
            return 1
        fi
        local combined_now
        combined_now=$(ethtool -l "${IFACE}" 2>/dev/null | awk '/^Current hardware settings:/{f=1; next} f && /^Combined:/{print $2; exit}')
        if [[ "${combined_now:-}" != "${q_count}" ]]; then
            echo "[!] NIC combined queues (${combined_now:-unknown}) != configured queue_count (${q_count}) on ${IFACE}" >&2
            return 1
        fi
    fi
    echo "[*] Configuring NIC ring sizes rx 8192 tx 8192 on ${IFACE}..."
    ethtool -G "${IFACE}" rx 8192 tx 8192 || true

    # P0-RSS 2026-08-02: 更换 Toeplitz hash key 以消除 1000 并发下的
    # Shard 2 偏斜（52%→25%）。实测旧 key 在 2 远程主机 × 1000 连接时
    # 将 52% 流量映射到单一 RX queue。新 key 使 4 queue 分布均衡（~25%）。
    # 若更换 NIC 或驱动，需重新验证分布。
    RSS_KEY="55:50:00:ae:96:78:e5:57:f6:49:98:98:dd:f4:85:ec:fe:f3:3d:01:2f:2d:9c:eb:38:c4:48:c1:f3:8e:d6:2c:b6:13:ad:f8:d4:ef:b5:40"
    if [[ "$rss_mode" != udp4 ]]; then
        echo "[*] Setting RSS hash key on ${IFACE}..."
        ethtool -X "${IFACE}" hkey "${RSS_KEY}" || true
        CURRENT_KEY=$(ethtool -x "${IFACE}" 2>/dev/null | awk '/RSS hash key:/{getline; print; exit}' | tr -d ':[:space:]')
        EXPECTED_KEY=$(printf '%s' "${RSS_KEY}" | tr -d ':')
        if [ -n "${CURRENT_KEY}" ] && [ "${CURRENT_KEY}" != "${EXPECTED_KEY}" ]; then
            echo "[!] RSS key mismatch: expected ${EXPECTED_KEY}, got ${CURRENT_KEY}"
        fi
    fi

    # Pre-warm kernel ARP cache so zlstackd can inherit it via SharedNetCache.
    # The host routes are installed again after XDP attach below because ixgbe
    # may reset the interface while attaching the driver-mode program.
    for remote_host in ${GEN1_IP:-192.168.2.31} ${GEN2_IP:-192.168.2.32}; do
        # ens18 and ens16f0 are both in 192.168.2.0/24. A plain `ip route add`
        # is not enough when an old host route already points at ens18, and
        # then the AF_XDP TX reply leaves through the management NIC. Replace
        # the route explicitly and bind its source address to the XDP NIC.
        ip route del "${remote_host}/32" 2>/dev/null || true
        # ethtool queue/ring reconfiguration can temporarily remove the data
        # IP.  Before XDP is mounted, install only a device route; the
        # source-qualified route is installed after the IP restoration check
        # below.  Otherwise `ip route ... src` fails with Invalid prefsrc.
        if ! ip route replace "${remote_host}/32" dev "${IFACE}" metric 10 2>/dev/null; then
            echo "[!] Failed to install ${remote_host}/32 via ${IFACE}; removing stale route and retrying..."
            ip route del "${remote_host}/32" dev ens18 2>/dev/null || true
            ip route replace "${remote_host}/32" dev "${IFACE}" metric 10
        fi
        if ! ip route get "${remote_host}" | grep -q "dev ${IFACE}"; then
            echo "[!] Route validation failed for ${remote_host}; current route: $(ip route get "${remote_host}" 2>&1)" >&2
            return 1
        fi
        echo "[*] Route ${remote_host}: $(ip route get "${remote_host}")"
        ping -c 1 -W 1 "${remote_host}" -I "${IFACE}" >/dev/null 2>&1 || true
    done

    echo "[*] Loading XDP BPF on ${IFACE}..."
    rss_mounted=1
    "$BPF_SCRIPT" mount "$IFACE" plugin

    # ixgbe may briefly reconfigure the interface while driver-mode XDP is
    # attached. Wait for the XDP source address to be visible again before
    # installing routes with an explicit preferred source.
    ip link set dev "${IFACE}" up 2>/dev/null || true
    for i in $(seq 1 20); do
        if ip -4 addr show dev "${IFACE}" | grep -qE "inet ${SUT_IP}/"; then
            break
        fi
        ip link set dev "${IFACE}" up 2>/dev/null || true
        ip -4 addr add "${SUT_IP}/24" dev "${IFACE}" 2>/dev/null || true
        sleep 1
    done
    if ! ip -4 addr show dev "${IFACE}" | grep -qE "inet ${SUT_IP}/"; then
        echo "[!] ${SUT_IP} is not assigned to ${IFACE} after XDP attach" >&2
        return 1
    fi

    for remote_host in ${GEN1_IP:-192.168.2.31} ${GEN2_IP:-192.168.2.32} ${GEN1_IP2:-192.168.2.34} ${GEN1_IP3:-192.168.2.35} ${GEN2_IP2:-192.168.2.36} ${GEN2_IP3:-192.168.2.37}; do
        ip route del "${remote_host}/32" dev ens18 2>/dev/null || true
        ip route del "${remote_host}/32" 2>/dev/null || true
        for r_try in $(seq 1 10); do
            ip route replace "${remote_host}/32" dev "${IFACE}" src "${SUT_IP}" metric 10 2>/dev/null || true
            ip route flush cache 2>/dev/null || true
            if ip route get "${remote_host}" | grep -q "dev ${IFACE}.*src ${SUT_IP}"; then
                break
            fi
            sleep 0.5
        done
        if [ "$remote_host" = "${GEN1_IP:-192.168.2.31}" ] || [ "$remote_host" = "${GEN1_IP2:-192.168.2.34}" ] || [ "$remote_host" = "${GEN1_IP3:-192.168.2.35}" ]; then
            ip neigh replace "${remote_host}" lladdr bc:24:11:cc:8e:a8 dev "${IFACE}" nud permanent
        elif [ "$remote_host" = "${GEN2_IP:-192.168.2.32}" ] || [ "$remote_host" = "${GEN2_IP2:-192.168.2.36}" ] || [ "$remote_host" = "${GEN2_IP3:-192.168.2.37}" ]; then
            ip neigh replace "${remote_host}" lladdr bc:24:11:79:53:b8 dev "${IFACE}" nud permanent
        fi
        if ! ip route get "${remote_host}" | grep -q "dev ${IFACE}.*src ${SUT_IP}"; then
            echo "[!] Post-XDP route validation failed for ${remote_host}: $(ip route get "${remote_host}" 2>&1)" >&2
            return 1
        fi
        LOCAL_MAC=$(cat "/sys/class/net/${IFACE}/address" 2>/dev/null || echo "6c:92:bf:27:e6:82")
        ssh -b ${MGMT_IP:-192.168.2.149} -o ConnectTimeout=2 -o StrictHostKeyChecking=no -o BatchMode=yes "$remote_host" \
            "dev=\$(ip route get ${SUT_IP} | awk '{for(i=1;i<=NF;i++) if(\$i==\"dev\") {print \$(i+1); exit}}'); if [ -n \"\$dev\" ]; then ip neigh replace ${SUT_IP} lladdr ${LOCAL_MAC} nud permanent dev \"\$dev\" 2>/dev/null || true; fi" 2>/dev/null || true
        echo "[*] Post-XDP route ${remote_host}: $(ip route get "${remote_host}")"
    done

    # IRQ/NAPI 亲和性：将 ens16f0 的 4 个队列 IRQ 精准 1:1 对齐到 CPU 1..4（与 IO worker 0..3 同核）
    # 彻底杜绝跨核 IPI 抖动，并严格避开 CPU 0（专供 OS/ens18/SSH）与 CPU 5..8（Processing Workers）
    echo "[*] Aligning NIC Queue IRQs 1:1 to CPU 1..4 (aligned with IO workers on CPU 1..4)..."
    for q in 0 1 2 3; do
        irq=$(grep "${IFACE}-TxRx-$q" /proc/interrupts 2>/dev/null | head -n 1 | awk '{print $1}' | tr -d ':' || true)
        if [ ! -z "$irq" ]; then
            mask=$(printf "%x" $((1 << (q + 1))))
            echo "    Mapping IRQ $irq (${IFACE}-TxRx-$q) to CPU mask $mask (CPU $((q + 1)))"
            echo "$mask" > "/proc/irq/$irq/smp_affinity" 2>/dev/null || true
        fi
    done
    # 确保管理网卡（ens18 / virtio2）的所有中断始终牢固锁定在 CPU 0 (mask 1)
    echo "[*] Re-asserting management NIC (virtio2) IRQs pinned to CPU 0 (mask 1)..."
    for irq in $(grep virtio2 /proc/interrupts | awk '{print $1}' | tr -d ':'); do
        echo 1 > "/proc/irq/$irq/smp_affinity" 2>/dev/null || true
    done

    # CPU 隔离：zlstackd 绑定到 CPU 0-8（IO workers 0-3 + processing worker
    # 4..7 + App Runtime worker 8）。
    # zlwebserver 排除 CPU 4（0-3,5-7），避免抢占 processing worker。
    # 根因：zlwebserver 抢占 zlstackd processing worker，
    # 导致 ingest 长尾 10ms+，请求超时，QPS 大幅下降。
    # 单实例守卫：若已有一个 zlstackd 存活，拒绝再启动第二个。
    # 两个 daemon 并存时，后启动者的 cleanupStaleOwners 会按 PID/generation
    # 差异删除先启动者的 xdp 重定向/owner 登记，导致间歇性连接拒绝
    # （port 8080 从 BPF map 消失）。启动前先探测，已存活则明确报错。
    if pgrep -x zlstackd >/dev/null 2>&1; then
        echo "[!] zlstackd 已在运行（$(pgrep -x zlstackd | tr '\n' ' ')），拒绝重复启动。请先 stop。" >&2
        return 1
    fi

    # user-direct 双进程部署：协议栈与应用跨进程，ACK 决策点上 TX 环必然为空，
# zlink 的"环空即立即发纯 ACK"启发式会退化成每请求一个独立纯 ACK
# （实测 H1 为 0.573 个/请求、TX 包数 +57%）。打开强化捎带确认后降为 0.000，
# H1 QPS +16.5%、H2 +4.4%、H3 无影响（QUIC 走 UDP）。
# 推迟的确认由 zlink 的 delayed_ack_timeout_ms 上限定时器兜底（默认 40ms，
# 满足 RFC 1122 §4.2.3.2 的 ≤500ms 上限），不再依赖对端重传兜底；
# 可用 ZLSTACK_TCP_DEFER_PURE_ACK=0 关闭以恢复旧行为。
echo "[*] Starting zlstackd (control plane, CPU ${DAEMON_CPUS})..."
    if [[ -n "$DAEMON_CPUS" ]]; then
        nohup setsid env MALLOC_ARENA_MAX=4 ZLSTACK_CONFIG_FILE="${ROOT_DIR}/zlstack.toml" \
            ZLSTACK_DAEMON=1 ZLSTACK_BACKEND="${AF_XDP_BACKEND}" ZLSTACK_AF_XDP_SIM="${AF_XDP_SIM}" ZLSTACK_RX_SPSC="${RX_SPSC}" ZLSTACK_APP_SHARD_PROTOCOL_OWNER="${APP_SHARD_PROTOCOL_OWNER}" ZLSTACK_TYPED_TX_DESCRIPTOR="${TYPED_TX_DESCRIPTOR}" \
            ZLSTACK_TCP_ENABLE_DELAYED_ACK="${ZLSTACK_TCP_ENABLE_DELAYED_ACK:-1}" ZLSTACK_TCP_DEFER_PURE_ACK="${ZLSTACK_TCP_DEFER_PURE_ACK:-1}" ZLSTACK_ADAPTIVE_POLL_WAKE="${ZLSTACK_ADAPTIVE_POLL_WAKE:-1}" \
            taskset -c "$DAEMON_CPUS" "$ZLSERVER" </dev/null > /tmp/zlstackd.log 2>&1 &
    else
        nohup setsid env MALLOC_ARENA_MAX=4 ZLSTACK_CONFIG_FILE="${ROOT_DIR}/zlstack.toml" \
            ZLSTACK_DAEMON=1 ZLSTACK_BACKEND="${AF_XDP_BACKEND}" ZLSTACK_AF_XDP_SIM="${AF_XDP_SIM}" ZLSTACK_RX_SPSC="${RX_SPSC}" ZLSTACK_APP_SHARD_PROTOCOL_OWNER="${APP_SHARD_PROTOCOL_OWNER}" ZLSTACK_TYPED_TX_DESCRIPTOR="${TYPED_TX_DESCRIPTOR}" \
            ZLSTACK_TCP_ENABLE_DELAYED_ACK="${ZLSTACK_TCP_ENABLE_DELAYED_ACK:-1}" ZLSTACK_TCP_DEFER_PURE_ACK="${ZLSTACK_TCP_DEFER_PURE_ACK:-1}" ZLSTACK_ADAPTIVE_POLL_WAKE="${ZLSTACK_ADAPTIVE_POLL_WAKE:-1}" \
            "$ZLSERVER" </dev/null > /tmp/zlstackd.log 2>&1 &
    fi
    ZLS_PID=$!
    if [[ "$rss_mode" == off ]]; then disown "$ZLS_PID"; else rss_children+=("$ZLS_PID"); fi
    echo "$ZLS_PID" > /tmp/zlstackd.pid

    for i in $(seq 1 10); do
        if [ -S /var/run/zlstack-mgmt.sock ]; then break; fi
        sleep 1
    done
    for i in $(seq 1 10); do
        if python3 -c "import socket; s=socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET); s.connect('/var/run/zlstack.sock'); s.close()" 2>/dev/null; then break; fi
        sleep 1
    done
    if ! kill -0 "$ZLS_PID" 2>/dev/null; then
        echo "[!] zlstackd exited during startup (see /tmp/zlstackd.log; config preflight failures are logged there)" >&2
        return 1
    fi

    # 使用 driver-mode XDP。ixgbe driver 支持 bpf_redirect_map 到 XSKMAP，
    # generic mode 存在 ~20% 的静默丢包（xdp_do_generic_redirect copy 失败）。
    echo "[*] XDP status:"
    bpftool net list 2>/dev/null || true

    # Start one independent App process per requested port. The daemon remains
    # the sole physical AF_XDP owner; every webserver uses the UDS/SHM client
    # path and gets a distinct listener/runtime/SHM identity.
    echo "[*] Starting ${app_count} zlwebserver App process(es)..."
    for app_idx in $(seq 1 "$app_count"); do
        if [[ "${ZLSTACK_SO_REUSEPORT:-0}" == "1" ]]; then
            app_port="${ZLWEBSERVER_PORT:-8080}"
            app_tls_port="${ZLWEBSERVER_TLS_PORT:-8443}"
            app_quic_port="${ZLWEBSERVER_QUIC_PORT:-9443}"
        else
            app_port=$((8080 + app_idx - 1))
            app_tls_port=$((8443 + app_idx - 1))
            app_quic_port=$((9443 + app_idx - 1))
        fi
        app_log="/tmp/zlwebserver_${app_idx}.log"
        app_pid="/tmp/zlwebserver_${app_idx}.pid"

        # 方案 1: 在多 App 模式下，按分配核心数动态对齐 Worker 线程数，消除同核自旋争抢
        # 默认 worker 数与 App shard/subring 数对齐（单 App 4、双 App 2、四 App 1）；
        # 动态子环表下可显式设置 ZLSTACK_APP_SHARD_COUNT=8 与 ZLWEBSERVER_WORKERS=8。
        app_workers="${ZLWEBSERVER_WORKERS:-${ZLSTACK_APP_SHARD_COUNT:-}}"
        if [[ -z "$app_workers" ]]; then
            app_workers=$(( q_count / app_count ))
            (( app_workers < 1 )) && app_workers=1
            (( app_workers > 16 )) && app_workers=16
        fi

        app_env=(
            "MALLOC_ARENA_MAX=4"
            "ZLSTACK_CONFIG_FILE=${ROOT_DIR}/zlstack.toml"
            "ZLSTACK_BACKEND=${AF_XDP_BACKEND}"
            "ZLSTACK_AF_XDP_SIM=${AF_XDP_SIM}"
            "ZLSTACK_RX_SPSC=${RX_SPSC}"
            "ZLSTACK_APP_SHARD_PROTOCOL_OWNER=${APP_SHARD_PROTOCOL_OWNER}"
            "ZLSTACK_TYPED_TX_DESCRIPTOR=${TYPED_TX_DESCRIPTOR}"
            "ZLWEBSERVER_CONFIG=${ZLWEB_CONF}"
            "ZLWEBSERVER_DRIVER=${ZLWEBSERVER_DRIVER:-user-direct}"
            "ZLWEBSERVER_PORT=${app_port}"
            "ZLWEBSERVER_TLS_PORT=${app_tls_port}"
            "ZLWEBSERVER_QUIC_PORT=${app_quic_port}"
            "ZLWEBSERVER_ENABLE_HTTP3=${ZLWEBSERVER_ENABLE_HTTP3:-true}"
            "ZLWEBSERVER_IDLE_TIMEOUT_SECS=${ZLWEBSERVER_IDLE_TIMEOUT_SECS:-10}"
            "ZLWEBSERVER_MAX_CONNS_PER_WORKER=${ZLWEBSERVER_MAX_CONNS_PER_WORKER:-65536}"
            "ZLWEBSERVER_WORKERS=${app_workers:-4}"
            "LD_LIBRARY_PATH=${ROOT_DIR}/zig-out/lib:${LD_LIBRARY_PATH:-}"
        )
        if [[ -n "${ZLWEBSERVER_ZERO_COPY_TX:-}" ]]; then
            app_env+=("ZLWEBSERVER_ZERO_COPY_TX=${ZLWEBSERVER_ZERO_COPY_TX}")
        fi
        # 若已启用 cgroup v2 隔离分区（/sys/fs/cgroup/datapath 为 isolated），
        # root cgroup 仅允许 0-7；必须在 taskset 到 8-15 之前先进入 datapath，
        # 否则 cpuset 会拒绝该绑定，导致 App 启动失败。
        if (( app_count == 1 )); then
            if [[ -n "$APP_CPUS" ]]; then
                (cd "${ROOT_DIR}/../zlwebserver" && exec setsid env "${app_env[@]}" \
                    sh -c 'echo $$ > /sys/fs/cgroup/datapath/cgroup.procs 2>/dev/null || true; exec taskset -c "$1" "$2"' \
                    _ "$APP_CPUS" "$ZLWEB" </dev/null >"$app_log" 2>&1) &
            else
                (cd "${ROOT_DIR}/../zlwebserver" && exec setsid env "${app_env[@]}" "$ZLWEB" </dev/null >"$app_log" 2>&1) &
            fi
        else
            # Default to NUMA 1 non-overlapping cores (8-15) for multi-App.
            app_cpu_var="ZLSTACK_APP_CPUS_${app_idx}"
            app_cpu_set="${!app_cpu_var:-}"
            if [[ -z "$app_cpu_set" ]]; then
                if [[ "$app_count" -eq 2 ]]; then
                    if (( app_idx == 1 )); then
                        app_cpu_set="8-11"
                    elif (( app_idx == 2 )); then
                        app_cpu_set="12-15"
                    fi
                elif [[ "$app_count" -eq 4 ]]; then
                    if (( app_idx == 1 )); then
                        app_cpu_set="8-9"
                    elif (( app_idx == 2 )); then
                        app_cpu_set="10-11"
                    elif (( app_idx == 3 )); then
                        app_cpu_set="12-13"
                    elif (( app_idx == 4 )); then
                        app_cpu_set="14-15"
                    fi
                fi
            fi
            if [[ -n "$app_cpu_set" ]]; then
                echo "[*] App ${app_idx} CPU set=${app_cpu_set} workers=${app_workers:-4}"
                (cd "${ROOT_DIR}/../zlwebserver" && exec setsid env "${app_env[@]}" \
                    sh -c 'echo $$ > /sys/fs/cgroup/datapath/cgroup.procs 2>/dev/null || true; exec taskset -c "$1" "$2"' \
                    _ "$app_cpu_set" "$ZLWEB" </dev/null >"$app_log" 2>&1) &
            else
                (cd "${ROOT_DIR}/../zlwebserver" && exec setsid env "${app_env[@]}" "$ZLWEB" </dev/null >"$app_log" 2>&1) &
            fi
        fi
        app_pid_value=$!
        if [[ "$rss_mode" != off ]]; then rss_children+=("$app_pid_value"); fi
        echo "$app_pid_value" > "$app_pid"
        if [[ "$rss_mode" == off ]]; then disown "$app_pid_value" 2>/dev/null || true; fi
        echo "$app_pid_value" > "$app_pid"
        if (( app_idx == 1 )); then
            echo "$app_pid_value" > /tmp/zlwebserver.pid
        fi
        echo "[*] App ${app_idx} PID=${app_pid_value} port=${app_port} log=${app_log}"
    done

    sleep 3
    for app_idx in $(seq 1 "$app_count"); do
        app_pid="/tmp/zlwebserver_${app_idx}.pid"
        app_log="/tmp/zlwebserver_${app_idx}.log"
        if ! [[ -s "$app_pid" ]] || ! kill -0 "$(cat "$app_pid")" 2>/dev/null; then
            echo "[!] zlwebserver App ${app_idx} failed to start" >&2
            tail -20 "$app_log" >&2 || true
            return 1
        fi
    done

    # The launcher may return before detached children settle. Refuse to report
    # success unless the daemon and every requested App remain alive.
    for i in $(seq 1 10); do
        all_alive=true
        pgrep -x zlstackd >/dev/null 2>&1 || all_alive=false
        for app_idx in $(seq 1 "$app_count"); do
            app_pid="/tmp/zlwebserver_${app_idx}.pid"
            if ! [[ -s "$app_pid" ]] || ! kill -0 "$(cat "$app_pid")" 2>/dev/null; then all_alive=false; fi
        done
        $all_alive && break
        sleep 1
    done
    if ! pgrep -x zlstackd >/dev/null 2>&1; then
        echo "[!] zlstackd did not remain alive after start" >&2
        tail -40 /tmp/zlstackd.log >&2 || true
        return 1
    fi
    for app_idx in $(seq 1 "$app_count"); do
        app_pid="/tmp/zlwebserver_${app_idx}.pid"
        if ! [[ -s "$app_pid" ]] || ! kill -0 "$(cat "$app_pid")" 2>/dev/null; then
            echo "[!] App ${app_idx} did not remain alive after start" >&2
            return 1
        fi
    done

    if [[ "$rss_mode" != off ]]; then
        # XSK setup can be deferred until an App registers with the daemon.
        local rss_action=check
        [[ "$rss_mode" != udp4 ]] || rss_action=apply
        python3 "$ROOT_DIR/scripts/lib/afxdp_rss.py" "$rss_action" "$IFACE" "$ZLS_PID" "$rss_base" "$rss_count"
        if [[ "$rss_mode" == "check" ]]; then
            local probe_port="${ZLWEBSERVER_PORT:-8080}"
            local probe_host="${GEN1_IP:-${LOADGEN1_IP:-}}"
            if [[ -z "$probe_host" && -n "${REMOTE_HOSTS_STR:-}" ]]; then
                probe_host="${REMOTE_HOSTS_STR%% *}"
            fi
            local probe_user="${SSH_USER:-root}"
            if [[ -z "$probe_host" ]]; then
                echo "[!] AF_XDP_RSS_MODE=check: GEN1_IP unset; skipping traffic coverage assertion" >&2
            else
                echo "[*] RSS coverage warmup: ${probe_host} -> ${SUT_IP}:${probe_port} (c=1000, 5s)"
                ssh -o BatchMode=yes -o StrictHostKeyChecking=no -o ConnectTimeout=5 "${probe_user}@${probe_host}" \
                    "if command -v wrk >/dev/null 2>&1; then wrk -t4 -c1000 -d5s http://${SUT_IP}:${probe_port}/ >/dev/null 2>&1; else for i in \$(seq 1 500); do curl -s -o /dev/null http://${SUT_IP}:${probe_port}/ || true; done; fi" || true
                if ! python3 "$ROOT_DIR/scripts/lib/rss_coverage.py" \
                    --base "$rss_base" --count "$rss_count" \
                    --max-deviation-pct "${AF_XDP_RSS_MAX_DEVIATION_PCT:-35}" \
                    --min-hits "${AF_XDP_RSS_MIN_HITS:-1000}"; then
                    echo "[!] RSS coverage assertion failed (AF_XDP_RSS_MAX_DEVIATION_PCT=${AF_XDP_RSS_MAX_DEVIATION_PCT:-35})" >&2
                    return 1
                fi
            fi
        fi
        trap - EXIT INT TERM HUP
        disown "${rss_children[@]}" 2>/dev/null || true
    fi
    echo "[*] zlstackd log: /tmp/zlstackd.log"
    echo "[*] App logs: /tmp/zlwebserver_<n>.log"
}

stop_all() {
    echo "[*] Stopping zlwebserver..."
    pkill -9 -x zlwebserver 2>/dev/null || true
    pkill -9 -x zlstackd 2>/dev/null || true
    for _ in $(seq 1 10); do
        if ! pgrep -x zlstackd >/dev/null 2>&1 && ! pgrep -x zlwebserver >/dev/null 2>&1; then break; fi
        sleep 0.5
    done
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
    rm -f /tmp/zlstackd.pid /tmp/zlwebserver.pid /tmp/zlwebserver_*.pid /var/run/zlstack.sock /var/run/zlstack-mgmt.sock
    # Pool paths have per-registration ownership; do not remove them by glob.

    # 清理远程测试主机路由
    for remote_host in ${GEN1_IP:-192.168.2.31} ${GEN2_IP:-192.168.2.32}; do
        ip route del "${remote_host}/32" dev "${IFACE}" 2>/dev/null || true
    done
    ip rule del pref 100 from "${MGMT_IP}/32" table "${MGMT_ROUTE_TABLE}" 2>/dev/null || true
    ip route flush table "${MGMT_ROUTE_TABLE}" 2>/dev/null || true

    echo "[*] Unloading XDP BPF..."
    "$BPF_SCRIPT" unmount "$IFACE" 2>/dev/null || true

    # 释放预留的 HugePages 大页内存，避免残留死锁物理内存给宿主机
    echo "[*] Resetting hugepages to 0..."
    echo 0 > /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages 2>/dev/null || true

    # 用户态项目：不依赖内核驱动重载（rmmod/modprobe）。
    # kill -9 后内核 XSK queue bindings 需要时间释放，
    # 等待 3s 让内核自然清理，避免 EBUSY。
    echo "[*] Waiting 3s for kernel XSK binding cleanup..."
    sleep 3
    python3 "$ROOT_DIR/scripts/lib/afxdp_rss.py" restore "$IFACE"
}

status_all() {
    echo "=== zlstackd ==="
    pgrep -a zlstackd || echo "stopped"
    echo "=== zlwebserver Apps ==="
    for pid_file in /tmp/zlwebserver_*.pid; do
        [[ -e "$pid_file" ]] || continue
        app_idx="${pid_file##*/zlwebserver_}"
        app_idx="${app_idx%.pid}"
        pid=$(cat "$pid_file" 2>/dev/null || true)
        if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
            echo "App ${app_idx}: pid=${pid} alive"
        else
            echo "App ${app_idx}: stopped"
        fi
    done
    pgrep -a zlwebserver || echo "stopped"
    echo "=== XDP ==="
    bpftool net list 2>/dev/null || echo "no xdp"
}

CMD="${1:-help}"
case "$CMD" in
    build)  build_all ;;
    start)  start_all "${2:-1}" ;;
    stop)   stop_all ;;
    restart) stop_all; sleep 1; start_all "${2:-1}" ;;
    status) status_all ;;
    bench)  bash "${ROOT_DIR}/plans/2026-06-21-bench.bash" ;;
    *)      usage ;;
esac
