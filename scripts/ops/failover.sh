#!/usr/bin/env bash
# ==============================================================================
# failover.sh - ZLStack 生产容灾一键逃生与内核协议栈回退脚本
#
# 规范锚定：zldoc/1002/1002-04-observability-disaster-recovery-and-soak.md §Task 4.2
# 目标：故障触发后 30 秒内业务恢复对客户端响应 (SLA 兜底保活)
#
# 用法：
#   ./scripts/ops/failover.sh --to-user    # 故障后 fail-back 恢复 AF_XDP 用户态驱动（唯一恢复手段）
#   ./scripts/ops/failover.sh --status     # 查询当前驱动运行态与监听健康度
#   ./scripts/ops/failover.sh --to-posix   # 已废止：af_xdp 不支持降级到内核 POSIX（降级=拆除数据面=宕机）
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# 读取环境变量文件（若存在）
if [[ -f "${SCRIPT_DIR}/../benchmark.env" ]]; then
    # shellcheck disable=SC1091
    source "${SCRIPT_DIR}/../benchmark.env"
fi

IFACE="${SUT_IFACE:-ens16f1}"
PORT="${PORT:-8080}"
ACTION="status"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --to-posix|--to-kernel|-k)
            ACTION="to_kernel"
            shift
            ;;
        --to-user|-u)
            ACTION="to_user"
            shift
            ;;
        --status|-s)
            ACTION="status"
            shift
            ;;
        --iface|-i)
            IFACE="$2"
            shift 2
            ;;
        --port|-p)
            PORT="$2"
            shift 2
            ;;
        --help|-h)
            echo "Usage: $0 [--to-user|--to-posix|--status] [--iface <dev>] [--port <port>]"
            echo "  --to-user, -u    Fail-back 恢复 AF_XDP 用户态驱动（唯一恢复手段）"
            echo "  --to-posix, -k   已废止：af_xdp 不支持降级到内核 POSIX（降级=宕机）"
            echo "  --status, -s     Inspect current networking driver and listen status"
            exit 0
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 1
            ;;
    esac
done

check_port_ready() {
    local target_port="$1"
    local max_wait=30
    local elapsed=0
    echo -n "[*] Waiting for port ${target_port} to respond..."
    while [[ $elapsed -lt $max_wait ]]; do
        if curl -s --connect-timeout 1 "http://127.0.0.1:${target_port}/" >/dev/null 2>&1 || \
           ss -lnt "( sport = :${target_port} )" | grep -q "${target_port}"; then
            echo " READY (${elapsed}s)"
            return 0
        fi
        sleep 1
        elapsed=$((elapsed + 1))
        echo -n "."
    done
    echo " TIMEOUT (>30s)"
    return 1
}

case "${ACTION}" in
    to_kernel)
        # 设计决议（2026-11-03，混沌 P3 取证）：af_xdp 用户态驱动 **不提供降级到内核
        # POSIX 栈的逃生路径**。原 --to-posix 实为“卸载 XDP + kill zlstackd + kill
        # zlwebserver”的拆除式切换：瞬间清空全部在途连接，再依赖另一套配置的二进制与
        # 内核侧接管。实测 to_kernel 裸拉 zlwebserver 未设 ZLWEBSERVER_CONFIG/CWD →
        # error: FileNotFound 秒退 → 端口 30s 不恢复 → 服务器宕机；而反向 --to-user
        # 在无 systemd 时又不会重启 daemon → 不可逆。底层网络栈的正确故障处理只有
        # “恢复正常（fail-back 到 af_xdp）”，降级兜底是错误做法，予以废止。
        echo "[✗] af_xdp 模式不支持降级到内核 POSIX 栈：降级 = 拆除数据面 = 断流宕机。" >&2
        echo "    故障请走 fail-back 恢复正常用户态驱动：$0 --to-user" >&2
        exit 2
        ;;

    to_user)
        echo "[*] === 恢复正常：fail-back 到 AF_XDP 用户态驱动 ==="
        START_TIME=$(date +%s)

        # 原实现在无 systemd unit 的部署下只打印一句提示、并不真正拉起 zlstackd，
        # 导致降级后不可恢复、宕机持续。现改为：优先用 systemd，否则委托本项目的
        # scripts/ops/start_af_xdp.sh restart（stop_all + start_all，快速重挂 XDP/路由/IRQ
        # 并重启 daemon+app，不触发重编译）。
        if systemctl is-enabled --quiet zlstack 2>/dev/null && systemctl is-enabled --quiet zlwebserver 2>/dev/null; then
            export ZLWEBSERVER_DRIVER=user-direct
            systemctl restart zlstack zlwebserver || true
        else
            bash "${SCRIPT_DIR}/start_af_xdp.sh" restart || true
        fi

        # af_xdp 健康不能用 127.0.0.1 curl 判（XDP 数据面不经内核回环；产品实测本机
        # curl .148 恒 000）。以 zlstackd 进程在跑 + XDP 已挂载在位为恢复成功信号；
        # 端到端连通性由控制机经数据面对端复核。
        echo "[*] Waiting for af_xdp recovery (zlstackd + XDP on ${IFACE})..."
        waited=0
        while [[ $waited -lt 30 ]]; do
            if pgrep -x zlstackd >/dev/null && ip link show dev "${IFACE}" 2>/dev/null | grep -q "xdp"; then
                echo "[✓] af_xdp 恢复正常：zlstackd 在跑、XDP 已挂载 (${IFACE})，耗时 $(( $(date +%s) - START_TIME ))s"
                exit 0
            fi
            sleep 1; waited=$((waited + 1))
        done
        echo "[✗] af_xdp 恢复超时（30s 内 zlstackd/XDP 未就位），请排查 /tmp/zlstackd.log" >&2
        exit 1
        ;;

    status)
        echo "=== ZLStack 容灾状态监控 ==="
        echo -n "XDP 挂载状态: "
        if ip link show dev "${IFACE}" 2>/dev/null | grep -q "xdp"; then
            echo "ACTIVE (用户态接管)"
        else
            echo "INACTIVE (内核协议栈接管)"
        fi

        echo -n "zlstackd 进程: "
        if pgrep -x zlstackd >/dev/null; then
            echo "RUNNING (PID: $(pgrep -x zlstackd | tr '\n' ' '))"
        else
            echo "STOPPED"
        fi

        echo -n "zlwebserver 进程: "
        if pgrep -x zlwebserver >/dev/null; then
            echo "RUNNING (PID: $(pgrep -x zlwebserver | tr '\n' ' '))"
        else
            echo "STOPPED"
        fi

        # af_xdp 数据面不经内核回环，127.0.0.1 curl 恒不响应属正常（非故障）；
        # 端到端连通性请从发压/控制机 curl 业务 IP，或看 zlstackd/App 进程与 XDP 在位。
        echo "业务端口 ${PORT}: af_xdp 模式下本机 127.0.0.1 探测不适用，请从对端机验证（已知限制）"
        ;;
esac
