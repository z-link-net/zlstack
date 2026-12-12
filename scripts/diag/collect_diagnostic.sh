#!/usr/bin/env bash
# =============================================================================
# collect_diagnostic.sh — ZLStack 一键全景现场快照诊断收集工具
#
# 功能：
#   一键收集现场故障诊断信息，包括：
#   1. 系统与硬件信息（内核版本、cmdline、CPU 拓扑、NUMA 节点、大页分布）
#   2. 网卡驱动与硬件状态（ethtool -S/-k/-g/-c、链路状态、队列配置）
#   3. eBPF / XDP 运行状态（bpftool net/prog/map list 及关键 map dump）
#   4. ZLStack 协议栈 UDS 诊断输出（show all, show drop, show flow, show mirror 等）
#   5. 共享内存（SHM）统计快照与转储
#   6. 关键进程状态与调用栈（ps, pstack/gdb 线程栈跟踪）
#   7. 配置 dump（zlstack.toml + 环境变量 + 启动参数）
#   8. TAP 抓包（30s tcpdump -i zl-tap0 -w，AF_XDP 模式跳过）
#   9. 内核环形缓冲区（dmesg tail 300）与 systemd 服务日志
#  10. 黑匣子飞行日志（FlightLog binary dump，若存在）
#
# 输出：
#   /var/log/zlstack/zlstack-diagnostic-<timestamp>.tar.gz
# =============================================================================

set -uo pipefail

TARGET_IFACE=""
OUTPUT_DIR="/var/log/zlstack"
TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
UDS_SOCK="${ZLSTACK_UDS_SOCK:-/var/run/zlstack/zlstack.sock}"
INCLUDE_GDB=true

usage() {
    cat <<EOF
ZLStack 一键现场快照诊断工具 (collect_diagnostic.sh)

用法:
  $0 [选项]

选项:
  -i, --interface <iface>   指定诊断网卡接口（默认自动探测）
  -o, --output-dir <dir>    指定快照打包输出目录（默认: /var/log/zlstack）
  -s, --sock <path>         指定 ZLStack UDS 管理套接字路径（默认: /var/run/zlstack/zlstack.sock）
  --no-gdb                  跳过 gdb/pstack 进程栈捕获（避免进程短暂冻结）
  -h, --help                显示帮助信息

示例:
  $0
  $0 -i eth0 -o /tmp
EOF
    exit 0
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -i|--interface)
            TARGET_IFACE="$2"
            shift 2
            ;;
        -o|--output-dir)
            OUTPUT_DIR="$2"
            shift 2
            ;;
        -s|--sock)
            UDS_SOCK="$2"
            shift 2
            ;;
        --no-gdb)
            INCLUDE_GDB=false
            shift
            ;;
        -h|--help)
            usage
            ;;
        *)
            echo "未知参数: $1" >&2
            usage
            ;;
    esac
done

# 确定网卡接口
if [ -z "$TARGET_IFACE" ]; then
    # 优先找默认路由网卡
    TARGET_IFACE=$(ip route show default 2>/dev/null | awk '/default/ {print $5}' | head -n 1 || true)
    if [ -z "$TARGET_IFACE" ]; then
        # 寻找除 lo 外的第一个 UP 网卡
        TARGET_IFACE=$(ip -o link show up 2>/dev/null | awk -F': ' '{print $2}' | grep -v 'lo' | head -n 1 || true)
    fi
fi

# 检查输出目录写入权限，若无权限则回退到 /tmp/zlstack-diag
if ! mkdir -p "$OUTPUT_DIR" 2>/dev/null; then
    OUTPUT_DIR="/tmp/zlstack-diag"
    mkdir -p "$OUTPUT_DIR"
fi

STAGE_DIR="$(mktemp -d /tmp/zlstack-diagnostic-${TIMESTAMP}-XXXXXX)"
ARCHIVE_NAME="zlstack-diagnostic-${TIMESTAMP}.tar.gz"
ARCHIVE_PATH="${OUTPUT_DIR}/${ARCHIVE_NAME}"

echo "================================================================="
echo " ZLStack 现场诊断快照采集启动"
echo " 采集时间:  $(date '+%Y-%m-%d %H:%M:%S')"
echo " 目标网卡:  ${TARGET_IFACE:-未指定}"
echo " 临时目录:  ${STAGE_DIR}"
echo " 归档输出:  ${ARCHIVE_PATH}"
echo "================================================================="

# 1. 系统与硬件环境
echo "[1/7] 收集系统硬件与内核配置..."
{
    echo "=== Date ==="
    date -u
    echo "=== Uname ==="
    uname -a
    echo "=== Cmdline ==="
    cat /proc/cmdline 2>/dev/null || true
    echo "=== Uptime ==="
    uptime
    echo "=== CPU Info ==="
    lscpu 2>/dev/null || true
    echo "=== Memory Info ==="
    cat /proc/meminfo 2>/dev/null || true
    echo "=== HugePages ==="
    grep -i huge /proc/meminfo 2>/dev/null || true
    cat /proc/mounts | grep hugetlbfs 2>/dev/null || true
    echo "=== NUMA Nodes ==="
    if command -v numactl >/dev/null 2>&1; then
        numactl --hardware 2>/dev/null || true
    fi
} > "${STAGE_DIR}/system_hardware.txt"

# 2. 网络与驱动配置
echo "[2/7] 收集网络接口与驱动状态..."
{
    echo "=== IP Addr ==="
    ip addr show 2>/dev/null || true
    echo "=== IP Link ==="
    ip link show 2>/dev/null || true
    echo "=== IP Route ==="
    ip route show 2>/dev/null || true
    echo "=== TC Qdisc ==="
    tc qdisc show 2>/dev/null || true

    if [ -n "$TARGET_IFACE" ]; then
        echo "=== Ethtool Driver Info (${TARGET_IFACE}) ==="
        ethtool -i "$TARGET_IFACE" 2>&1 || true
        echo "=== Ethtool Offloads (${TARGET_IFACE}) ==="
        ethtool -k "$TARGET_IFACE" 2>&1 || true
        echo "=== Ethtool Ring Buffers (${TARGET_IFACE}) ==="
        ethtool -g "$TARGET_IFACE" 2>&1 || true
        echo "=== Ethtool Coalesce (${TARGET_IFACE}) ==="
        ethtool -c "$TARGET_IFACE" 2>&1 || true
        echo "=== Ethtool Channels (${TARGET_IFACE}) ==="
        ethtool -l "$TARGET_IFACE" 2>&1 || true
        echo "=== Ethtool Statistics (${TARGET_IFACE}) ==="
        ethtool -S "$TARGET_IFACE" 2>&1 || true
    fi
} > "${STAGE_DIR}/nic_network.txt"

# 3. eBPF / XDP 状态
echo "[3/7] 收集 eBPF / XDP 运行状态..."
{
    if command -v bpftool >/dev/null 2>&1; then
        echo "=== BPF Net List ==="
        bpftool net list 2>&1 || true
        echo "=== BPF Prog List ==="
        bpftool prog list 2>&1 || true
        echo "=== BPF Map List ==="
        bpftool map list 2>&1 || true
    else
        echo "bpftool 未安装，跳过 BPF 探针采集"
    fi
} > "${STAGE_DIR}/ebpf_xdp.txt"

# 4. ZLStack 协议栈 UDS 诊断
echo "[4/7] 收集 ZLStack 协议栈管理诊断输出..."
mkdir -p "${STAGE_DIR}/uds_diagnostics"
if [ -S "$UDS_SOCK" ]; then
    send_uds_cmd() {
        local cmd="$1"
        local outfile="$2"
        if command -v nc >/dev/null 2>&1; then
            echo -e "${cmd}\nquit" | nc -U -w 1 "$UDS_SOCK" > "$outfile" 2>&1 || true
        elif command -v socat >/dev/null 2>&1; then
            echo -e "${cmd}\nquit" | socat - "UNIX-CONNECT:${UDS_SOCK}" > "$outfile" 2>&1 || true
        elif command -v python3 >/dev/null 2>&1; then
            python3 -c "
import socket, sys
try:
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(1.0)
    s.connect('${UDS_SOCK}')
    s.sendall(b'${cmd}\nquit\n')
    data = b''
    while True:
        chunk = s.recv(4096)
        if not chunk: break
        data += chunk
    s.close()
    sys.stdout.buffer.write(data)
except Exception as e:
    pass
" > "$outfile" 2>&1 || true
        fi
    }

    send_uds_cmd "show all" "${STAGE_DIR}/uds_diagnostics/show_all.txt"
    send_uds_cmd "show drop" "${STAGE_DIR}/uds_diagnostics/show_drop.txt"
    send_uds_cmd "show flow" "${STAGE_DIR}/uds_diagnostics/show_flow.txt"
    send_uds_cmd "show queue" "${STAGE_DIR}/uds_diagnostics/show_queue.txt"
    send_uds_cmd "show batch" "${STAGE_DIR}/uds_diagnostics/show_batch.txt"
    send_uds_cmd "show stage" "${STAGE_DIR}/uds_diagnostics/show_stage.txt"
    send_uds_cmd "show mirror" "${STAGE_DIR}/uds_diagnostics/show_mirror.txt"
    send_uds_cmd "show all-json" "${STAGE_DIR}/uds_diagnostics/show_all.json"
else
    echo "UDS socket ${UDS_SOCK} 不存在或服务未运行" > "${STAGE_DIR}/uds_diagnostics/not_running.txt"
fi

# 5. 共享内存 (SHM) 与 FlightLog 导出
echo "[5/7] 收集共享内存 (SHM) 与飞行日志快照..."
mkdir -p "${STAGE_DIR}/shm"
# 查找 /dev/shm 中的 zlstack 相关文件
for shm_f in /dev/shm/zlstack* /dev/shm/*zlink*; do
    if [ -f "$shm_f" ]; then
        cp -a "$shm_f" "${STAGE_DIR}/shm/" 2>/dev/null || true
    fi
done

# 如果存在 zlstat-bin 工具，执行一次统计转储
ZLSTAT_BIN=""
if [ -x "./zig-out/bin/zlstat-bin" ]; then
    ZLSTAT_BIN="./zig-out/bin/zlstat-bin"
elif command -v zlstat-bin >/dev/null 2>&1; then
    ZLSTAT_BIN="$(command -v zlstat-bin)"
fi

if [ -n "$ZLSTAT_BIN" ]; then
    "$ZLSTAT_BIN" --once > "${STAGE_DIR}/shm/zlstat_dump.txt" 2>&1 || true
fi

# 黑匣子 FlightLog 转储
for flog in /tmp/zlstack_flightlog.bin /var/run/zlstack/flightlog.bin /tmp/*flightlog*; do
    if [ -f "$flog" ]; then
        cp -a "$flog" "${STAGE_DIR}/" 2>/dev/null || true
    fi
done

# 6. 进程状态与调用栈跟踪
echo "[6/7] 收集进程状态与关键线程栈..."
{
    echo "=== PS Aux ZLStack ==="
    ps aux | grep -E 'zlstack|zlwebserver' | grep -v grep 2>&1 || true
} > "${STAGE_DIR}/processes.txt"

if [ "$INCLUDE_GDB" = true ]; then
    mkdir -p "${STAGE_DIR}/stack_traces"
    for pid in $(pgrep -f 'zlstackd|zlwebserver' || true); do
        if [ -n "$pid" ] && [ "$pid" != "$$" ]; then
            comm=$(cat "/proc/${pid}/comm" 2>/dev/null || echo "proc")
            trace_file="${STAGE_DIR}/stack_traces/${comm}_${pid}.trace"
            if command -v pstack >/dev/null 2>&1; then
                pstack "$pid" > "$trace_file" 2>&1 || true
            elif command -v gdb >/dev/null 2>&1; then
                gdb --batch -p "$pid" -ex "thread apply all bt" -ex "quit" > "$trace_file" 2>&1 || true
            fi
        fi
    done
fi

# 7. 配置 dump
echo "[7/9] 收集配置文件与环境变量..."
mkdir -p "${STAGE_DIR}/config"
{
    echo "=== ZLStack TOML ==="
    if [ -f "./zlstack.toml" ]; then
        cat ./zlstack.toml
    elif [ -f "/etc/zlstack/zlstack.toml" ]; then
        cat /etc/zlstack/zlstack.toml
    else
        echo "zlstack.toml 未找到"
    fi
    echo "=== ZLWebServer TOML ==="
    if [ -f "./../zlwebserver/zlwebserver.toml" ]; then
        cat ./../zlwebserver/zlwebserver.toml
    elif [ -f "/etc/zlstack/zlwebserver.toml" ]; then
        cat /etc/zlstack/zlwebserver.toml
    else
        echo "zlwebserver.toml 未找到"
    fi
    echo "=== Environment Variables (ZLSTACK/ZLWEBSERVER) ==="
    env | grep -iE 'ZLSTACK|ZLWEBSERVER|AF_XDP|XSK|SHM|HUGE|BPF' | sort 2>/dev/null || true
    echo "=== Benchmark Env ==="
    if [ -f "./scripts/benchmark.env" ]; then
        cat ./scripts/benchmark.env
    fi
    echo "=== Kernel Sysctl (Network) ==="
    sysctl net.core.netdev_max_backlog net.core.somaxconn net.ipv4.tcp_max_syn_backlog \
           net.ipv4.ip_local_port_range net.ipv4.tcp_tw_reuse \
           net.core.rmem_max net.core.wmem_max 2>/dev/null || true
} > "${STAGE_DIR}/config/config_dump.txt"

# 8. TAP 抓包 (30s)
echo "[8/9] 收集 TAP 抓包 (30s)..."
TAP_IFACE="zl-tap0"
if ip link show "$TAP_IFACE" >/dev/null 2>&1; then
    timeout 30 tcpdump -i "$TAP_IFACE" -c 5000 -w "${STAGE_DIR}/tap_capture.pcap" 2>/dev/null || true
    echo "TAP 抓包完成: ${TAP_IFACE} → tap_capture.pcap"
elif [ -n "$TARGET_IFACE" ]; then
    # AF_XDP 模式无 TAP 接口，抓物理网卡 5s 简短快照
    timeout 5 tcpdump -i "$TARGET_IFACE" -c 1000 -w "${STAGE_DIR}/nic_capture.pcap" 2>/dev/null || true
    echo "物理网卡抓包完成: ${TARGET_IFACE} → nic_capture.pcap (5s)"
else
    echo "未找到 TAP 接口或物理网卡，跳过抓包" > "${STAGE_DIR}/capture_skipped.txt"
fi

# 9. 内核与系统日志
echo "[9/9] 收集 dmesg 与系统日志..."
{
    echo "=== Dmesg (Tail 300) ==="
    dmesg | tail -n 300 2>&1 || true
} > "${STAGE_DIR}/dmesg_tail.txt"

if command -v journalctl >/dev/null 2>&1; then
    journalctl -u zlstack -u zlwebserver -n 300 --no-pager > "${STAGE_DIR}/systemd_journal.txt" 2>&1 || true
fi

# 打包压缩
echo "正在打包快照归档..."
tar -czf "${ARCHIVE_PATH}" -C "$(dirname "${STAGE_DIR}")" "$(basename "${STAGE_DIR}")"
rm -rf "${STAGE_DIR}"

echo "================================================================="
echo "✓ 现场诊断快照采集完成！"
echo "归档路径: ${ARCHIVE_PATH}"
echo "文件大小: $(du -h "${ARCHIVE_PATH}" 2>/dev/null | awk '{print $1}')"
echo "================================================================="
exit 0
