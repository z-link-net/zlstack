#!/usr/bin/env bash
# zlstackd 启动/停止脚本示例：后端由配置文件 [network] backend 决定（不通过环境变量切换）
#
# 用法:
#   ./scripts/ops/start_zlstackd.example.sh [start|stop|status|restart] [配置文件路径]
#   省略子命令时默认 start；也可以直接传配置文件路径。
#
# 模式切换（编辑配置文件）:
#   [network]
#   backend = "af_xdp"   # 默认；需要 root/CAP_NET_ADMIN 与 XDP/大页环境
#   backend = "dpdk"     # 需要 -Dbackend=dpdk 构建；未编入时 daemon 会 fail-closed 退出
#   backend = "tap"      # 调试/无硬件依赖
#
# 可选环境变量（仅路径与运行参数，不参与模式选择）:
#   ZLSTACKD_BIN   zlstackd 二进制路径（默认 <repo>/zig-out/bin/zlstackd）
#   ZLSTACKD_CPUS  CPU 绑核列表（默认 1-7，空字符串表示不绑核）
#   ZLSTACKD_LOG   日志路径（默认 /tmp/zlstackd.log）
#   ZLSTACKD_PID   PID 文件（默认 /tmp/zlstackd.pid）
#   ZLSTACKD_STOP_TIMEOUT_SECS  SIGTERM 等待秒数（默认 30）
set -euo pipefail

usage() {
    awk 'NR == 1 { next } /^#/ { sub(/^# ?/, ""); print; next } { exit }' "$0"
}

die() {
    echo "start_zlstackd.example.sh: $*" >&2
    exit 1
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../lib/build_common.sh
source "${ROOT_DIR}/scripts/lib/build_common.sh"
BIN="${ZLSTACKD_BIN:-${ROOT_DIR}/zig-out/bin/zlstackd}"
CPU_SET="${ZLSTACKD_CPUS-1-7}"
LOG_FILE="${ZLSTACKD_LOG:-/tmp/zlstackd.log}"
PID_FILE="${ZLSTACKD_PID:-/tmp/zlstackd.pid}"
STOP_TIMEOUT_SECS="${ZLSTACKD_STOP_TIMEOUT_SECS:-30}"
PROC_NAME="zlstackd"

# 只读取 [network] 段内的 backend 键；未显式配置时按 zlstack 默认值 af_xdp 展示。
read_backend() {
    awk '
        /^[[:space:]]*\[/ {
            sec = $0
            gsub(/[][]|[[:space:]]/, "", sec)
            next
        }
        sec == "network" && /^[[:space:]]*backend[[:space:]]*=/ {
            line = $0
            sub(/#.*/, "", line)
            split(line, kv, "=")
            gsub(/[[:space:]"]/, "", kv[2])
            print kv[2]
            exit
        }
    ' "$1"
}

pid_is_running() {
    local pid="$1"
    [[ "${pid}" =~ ^[0-9]+$ ]] || return 1
    kill -0 "${pid}" 2>/dev/null || return 1
    local comm
    comm="$(cat "/proc/${pid}/comm" 2>/dev/null || true)"
    [[ "${comm}" == "${PROC_NAME}" ]]
}

cmd_start() {
    local conf="$1"

    require_min_stack_kb 8192 || exit 1
    [[ -x "${BIN}" ]] || die "二进制不存在或不可执行: ${BIN}（请先运行 zig build）"
    [[ -r "${conf}" ]] || die "配置文件不存在或不可读: ${conf}"

    local backend
    backend="$(read_backend "${conf}")"
    backend="${backend:-af_xdp}"
    case "${backend}" in
        af_xdp | dpdk | tap) ;;
        *) die "配置文件 [network] backend='${backend}' 非法，允许: af_xdp | dpdk | tap" ;;
    esac

    # PID 文件存在且进程身份匹配 → 拒绝重复启动；陈旧 PID 文件则清理。
    if [[ -f "${PID_FILE}" ]]; then
        local old_pid
        old_pid="$(cat "${PID_FILE}" 2>/dev/null || true)"
        if pid_is_running "${old_pid}"; then
            die "${PROC_NAME} 已在运行 pid=${old_pid}；请先执行 stop"
        fi
        rm -f "${PID_FILE}"
    fi
    if pgrep -x "${PROC_NAME}" >/dev/null 2>&1; then
        die "检测到其它 ${PROC_NAME} 进程在运行；请先停止旧进程（或使用 scripts/ops/restart_clean.sh）"
    fi

    if [[ "${backend}" != "tap" && "${EUID}" -ne 0 ]]; then
        echo "[!] backend=${backend} 通常需要 root/CAP_NET_ADMIN 与大页权限，当前非 root，启动可能失败" >&2
    fi

    local -a taskset_prefix=()
    if [[ -n "${CPU_SET}" ]] && command -v taskset >/dev/null 2>&1; then
        taskset_prefix=(taskset -c "${CPU_SET}")
    fi

    echo "[*] 启动 zlstackd"
    echo "    二进制:   ${BIN}"
    echo "    配置文件: ${conf}"
    echo "    后端:     ${backend}（来自配置文件 [network] backend）"
    echo "    日志文件: ${LOG_FILE}"
    if [[ ${#taskset_prefix[@]} -gt 0 ]]; then
        echo "    CPU 绑定: ${CPU_SET}"
    fi
    if [[ "${backend}" == "dpdk" ]]; then
        echo "    提示: DPDK 需以 -Dbackend=dpdk 构建；未编入时 daemon 会 fail-closed 退出"
    fi

    nohup env \
        ZLSTACK_CONFIG_FILE="${conf}" \
        LD_LIBRARY_PATH="${ROOT_DIR}/zig-out/lib:${LD_LIBRARY_PATH:-}" \
        "${taskset_prefix[@]}" "${BIN}" </dev/null >"${LOG_FILE}" 2>&1 &

    local pid=$!
    echo "${pid}" >"${PID_FILE}"
    echo "[*] zlstackd 已启动 pid=${pid}，PID 文件: ${PID_FILE}"
    echo "    查看日志: tail -f ${LOG_FILE}"
}

cmd_stop() {
    if [[ ! -f "${PID_FILE}" ]]; then
        echo "[*] ${PROC_NAME} 未运行（无 PID 文件）"
        return 0
    fi

    local pid
    pid="$(cat "${PID_FILE}" 2>/dev/null || true)"
    if [[ ! "${pid}" =~ ^[0-9]+$ ]]; then
        echo "[!] PID 文件内容非法: ${PID_FILE}" >&2
        rm -f "${PID_FILE}"
        return 1
    fi
    if ! kill -0 "${pid}" 2>/dev/null; then
        echo "[*] 进程 ${pid} 不存在，清理 PID 文件"
        rm -f "${PID_FILE}"
        return 0
    fi
    local comm
    comm="$(cat "/proc/${pid}/comm" 2>/dev/null || true)"
    if [[ "${comm}" != "${PROC_NAME}" ]]; then
        echo "[!] PID ${pid} 对应进程 '${comm}'，不是 ${PROC_NAME}，拒绝停止" >&2
        return 1
    fi

    echo "[*] 停止 ${PROC_NAME} pid=${pid}..."
    kill -TERM "${pid}" 2>/dev/null || true
    local i
    for ((i = 0; i < STOP_TIMEOUT_SECS * 10; i++)); do
        if ! kill -0 "${pid}" 2>/dev/null; then
            rm -f "${PID_FILE}"
            echo "[*] 已停止"
            return 0
        fi
        sleep 0.1
    done

    echo "[!] ${STOP_TIMEOUT_SECS}s 内未退出，发送 SIGKILL" >&2
    kill -KILL "${pid}" 2>/dev/null || true
    sleep 0.5
    if kill -0 "${pid}" 2>/dev/null; then
        echo "[!] 进程 ${pid} 仍然存在" >&2
        return 1
    fi
    rm -f "${PID_FILE}"
    echo "[*] 已强制停止"
}

cmd_status() {
    if [[ ! -f "${PID_FILE}" ]]; then
        echo "[*] ${PROC_NAME}: stopped"
        return 1
    fi
    local pid
    pid="$(cat "${PID_FILE}" 2>/dev/null || true)"
    if pid_is_running "${pid}"; then
        echo "[*] ${PROC_NAME}: running pid=${pid}"
        return 0
    fi
    echo "[*] ${PROC_NAME}: stopped（PID 文件陈旧: ${PID_FILE}）"
    return 1
}

CMD="start"
if (($# > 0)); then
    case "$1" in
        start | stop | status | restart)
            CMD="$1"
            shift
            ;;
        -h | --help)
            usage
            exit 0
            ;;
    esac
fi
CONF="${1:-${ZLSTACK_CONFIG_FILE:-${ROOT_DIR}/zlstack.toml}}"

case "${CMD}" in
    start) cmd_start "${CONF}" ;;
    stop) cmd_stop ;;
    status) cmd_status ;;
    restart)
        cmd_stop
        cmd_start "${CONF}"
        ;;
    *) die "未知子命令: ${CMD}" ;;
esac
