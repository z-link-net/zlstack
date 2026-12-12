#!/usr/bin/env bash
# ==============================================================================
# enable_pcap_mirror.sh - 控制 ZLStack 虚拟 TAP 抓包镜像通道
#
# 规范锚定：zldoc/1002/1002-04-observability-disaster-recovery-and-soak.md §Task 4.1
#          zldoc/1002/1002-11-observability-cli-and-toolchain.md §Task 11.5
#
# 用法：
#   ./scripts/diag/enable_pcap_mirror.sh [start|stop|status] [选项]
#   ./scripts/diag/enable_pcap_mirror.sh --port 8080 --sample-rate 10 --dev zl-tap0
#   ./scripts/diag/enable_pcap_mirror.sh --off
#   ./scripts/diag/enable_pcap_mirror.sh --status
# ==============================================================================

set -euo pipefail

ACTION="start"
PORT=0
RATE=1
DEV="zl0"
SOCKET_PATH=""

# 候选管理套接字路径
CANDIDATE_SOCKETS=(
    "/var/run/zlstack-mgmt.sock"
    "/var/run/zlstack_mgmt.sock"
    "/tmp/zlstack.sock"
)

# 寻找活动的管理套接字
find_socket() {
    if [[ -n "${ZLSTACK_MGMT_SOCK:-}" && -S "${ZLSTACK_MGMT_SOCK}" ]]; then
        echo "${ZLSTACK_MGMT_SOCK}"
        return 0
    fi
    for s in "${CANDIDATE_SOCKETS[@]}"; do
        if [[ -S "$s" ]]; then
            echo "$s"
            return 0
        fi
    done
    return 1
}

# 命令行解析
while [[ $# -gt 0 ]]; do
    case "$1" in
        start|on|enable)
            ACTION="start"
            shift
            ;;
        stop|off|disable)
            ACTION="stop"
            shift
            ;;
        status)
            ACTION="status"
            shift
            ;;
        --port|-p)
            PORT="${2:-0}"
            shift 2
            ;;
        --sample-rate|--rate|-r)
            RATE="${2:-1}"
            shift 2
            ;;
        --dev|-d)
            DEV="${2:-zl0}"
            shift 2
            ;;
        --off)
            ACTION="stop"
            shift
            ;;
        --status)
            ACTION="status"
            shift
            ;;
        --help|-h)
            echo "Usage: $0 [start|stop|status] [options]"
            echo "Options:"
            echo "  --port, -p <port>         Filter by TCP/UDP port (0 = all, default: 0)"
            echo "  --sample-rate, -r <rate>  Sample 1 out of every <rate> packets (default: 1)"
            echo "  --dev, -d <name>          TAP device name (default: zl0)"
            echo "  --off                     Disable TAP mirroring"
            echo "  --status                  Query TAP mirror status"
            exit 0
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 1
            ;;
    esac
done

SOCK=$(find_socket || true)
if [[ -z "${SOCK}" ]]; then
    echo "[!] Warning: No active zlstack management UDS socket found." >&2
    echo "[!] Checked: ${CANDIDATE_SOCKETS[*]}" >&2
    echo "[!] Ensure zlstackd is running." >&2
    exit 1
fi

case "${ACTION}" in
    start)
        CMD="mirror on --dev ${DEV} --rate ${RATE} --port ${PORT}"
        echo "[+] Enabling TAP mirror: dev=${DEV} rate=${RATE} port=${PORT} via ${SOCK}"
        RESPONSE=$(printf "%s\n" "${CMD}" | nc -U "${SOCK}" 2>/dev/null || true)
        echo "${RESPONSE}"
        ip link set dev "${DEV}" up 2>/dev/null || true
        echo "[✓] To capture packets: tcpdump -i ${DEV} -nn -vv"
        ;;
    stop)
        CMD="mirror off"
        echo "[+] Disabling TAP mirror via ${SOCK}"
        RESPONSE=$(printf "%s\n" "${CMD}" | nc -U "${SOCK}" 2>/dev/null || true)
        echo "${RESPONSE}"
        ;;
    status)
        CMD="mirror status"
        echo "[+] Querying TAP mirror status via ${SOCK}"
        RESPONSE=$(printf "%s\n" "${CMD}" | nc -U "${SOCK}" 2>/dev/null || true)
        echo "${RESPONSE}"
        ;;
esac
