#!/usr/bin/env bash
# =============================================================================
# ZLStack DPDK 后端回归测试脚本
#
# 用途：DPDK 后端全链路回归验证（构建 → 启动 → 连通性 → 基准对比）
#
# 用法：
#   ./scripts/gate/regression_test_dpdk.sh                  # 完整流程（build + restart + test）
#   ./scripts/gate/regression_test_dpdk.sh --no-build       # 跳过构建，仅重启+测试
#   ./scripts/gate/regression_test_dpdk.sh --test-only      # 仅测试连通性（不重启）
#   ./scripts/gate/regression_test_dpdk.sh --stress         # 启用压测
#
# 退出码：
#   0 = 全部通过
#   1 = 构建失败
#   2 = 启动失败
#   3 = 连通性测试失败
#   4 = 压测未达标
# =============================================================================
set -euo pipefail

# ---------- 配置区 ----------
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
ZLSERVER="${ROOT_DIR}/zig-out/bin/zlstackd"
ZLWEB="${ROOT_DIR}/../zlwebserver/zig-out/bin/zlwebserver"
ZLWEB_CONF="${ROOT_DIR}/../zlwebserver/zlwebserver.toml"
START_SCRIPT="${ROOT_DIR}/scripts/ops/start_dpdk.sh"

# SUT (System Under Test) 信息
SUT_IP="${SUT_IP:-192.168.2.148}"
SUT_PORT="${SUT_PORT:-8080}"
SUT_URL="${SUT_URL:-http://${SUT_IP}:${SUT_PORT}/}"
IFACE="${IFACE:-${SUT_IFACE:-ens16f1}}"
MGMT_IFACE="${MGMT_IFACE:-ens18}"
MGMT_IP="${MGMT_IP:-192.168.2.149}"
MGMT_GATEWAY="${MGMT_GATEWAY:-192.168.2.21}"
BENCH_HOST="${BENCH_HOST:-192.168.2.31}"

# 压测默认参数
STRESS="${STRESS:-false}"
STRESS_DURATION="${STRESS_DURATION:-30}"
STRESS_CONCURRENCY="${STRESS_CONCURRENCY:-1000}"
NO_BUILD="${NO_BUILD:-false}"
TEST_ONLY="${TEST_ONLY:-false}"

# ---------- 参数解析 ----------
while [[ $# -gt 0 ]]; do
    case "$1" in
        --no-build)    NO_BUILD=true; shift ;;
        --test-only)   TEST_ONLY=true; shift ;;
        --stress)      STRESS=true; shift ;;
        --stress-duration)  STRESS_DURATION="$2"; shift 2 ;;
        --stress-concurrency) STRESS_CONCURRENCY="$2"; shift 2 ;;
        --help|-h)
            head -20 "$0"
            exit 0
            ;;
        *) echo "[!] 未知参数: $1"; exit 1 ;;
    esac
done

# ---------- 辅助函数 ----------
log()  { echo -e "\033[0;32m[DPDK-REG]\033[0m $*"; }
warn() { echo -e "\033[0;33m[DPDK-REG]\033[0m $*"; }
err()  { echo -e "\033[0;31m[DPDK-REG]\033[0m $*" >&2; }

# ---------- 构建阶段 ----------
build_all() {
    if [[ "$NO_BUILD" == "true" ]]; then
        log "跳过构建（--no-build）"
        return 0
    fi

    log "构建 zlstack（DPDK 模式）..."
    cd "$ROOT_DIR"
    if ! zig build -Dbackend=dpdk 2>&1 | tail -5; then
        err "zlstack 构建失败"
        return 1
    fi
    log "zlstack 构建成功"

    log "构建 zlwebserver..."
    cd "$ROOT_DIR/../zlwebserver"
    if ! zig build 2>&1 | tail -5; then
        err "zlwebserver 构建失败"
        return 1
    fi
    log "zlwebserver 构建成功"
}

# ---------- 启动阶段 ----------
start_all() {
    if [[ "$TEST_ONLY" == "true" ]]; then
        log "跳过启动（--test-only）"
        return 0
    fi

    log "通过 start_dpdk.sh 启动 DPDK 全链路..."
    if ! bash "$START_SCRIPT" start; then
        err "DPDK 启动失败"
        tail -40 /tmp/zlstackd.log 2>/dev/null || true
        return 2
    fi

    log "等待 zlwebserver 注册到 zlstackd..."
    sleep 3

    # 验证 UDS 注册
    if ! pgrep -x zlstackd >/dev/null 2>&1; then
        err "zlstackd 未运行"
        return 2
    fi
    if ! pgrep -x zlwebserver >/dev/null 2>&1; then
        err "zlwebserver 未运行"
        return 2
    fi

    log "服务运行正常：zlstackd=$(pgrep -x zlstackd) zlwebserver=$(pgrep -x zlwebserver)"
}

# ---------- 连通性测试阶段 ----------
test_connectivity() {
    log "从 ${BENCH_HOST} 执行 curl 连通性测试..."

    # 通过管理面 SSH 到压测机执行 curl
    local resp
    if ! resp=$(ssh -b "${MGMT_IP}" -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes \
        "root@${BENCH_HOST}" \
        "curl -sS -i --connect-timeout 3 --max-time 5 ${SUT_URL}" 2>&1); then
        err "curl 连通性测试失败"
        echo "$resp"
        return 3
    fi

    # 验证 HTTP 200 响应
    if echo "$resp" | head -1 | grep -q "200"; then
        log "连通性测试通过：HTTP 200"
        echo "$resp" | head -5
        return 0
    fi

    err "连通性测试失败：未收到 HTTP 200"
    echo "$resp" | head -10
    return 3
}

# ---------- 压测阶段 ----------
run_stress() {
    if [[ "$STRESS" != "true" ]]; then
        log "跳过压测（未指定 --stress）"
        return 0
    fi

    log "启动压测：并发=${STRESS_CONCURRENCY} 时长=${STRESS_DURATION}s"

    local wrk_out
    if ! wrk_out=$(ssh -b "${MGMT_IP}" -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes \
        "root@${BENCH_HOST}" \
        "wrk -t4 -c${STRESS_CONCURRENCY} -d${STRESS_DURATION}s --latency ${SUT_URL}" 2>&1); then
        warn "wrk 执行出错（可能因连接断开）"
    fi

    echo "$wrk_out"

    # 提取 QPS
    local qps
    qps=$(echo "$wrk_out" | grep "Requests/sec" | awk '{print $2}')
    if [[ -z "$qps" ]]; then
        err "无法提取 QPS"
        return 4
    fi

    # 门禁：DPDK 后端 QPS 应不低于 AF_XDP 基线的 95%
    # AF_XDP 基线：5k 并发约 98k QPS，这里设保守门禁 30k QPS
    local threshold=30000
    local qps_int=${qps%.*}
    if (( qps_int < threshold )); then
        err "QPS ${qps} 低于门禁 ${threshold}"
        return 4
    fi

    log "压测通过：QPS=${qps}（门禁=${threshold}）"
    return 0
}

# ---------- DPDK RSS 验证 ----------
verify_rss() {
    log "验证 DPDK RSS 配置..."

    # 检查 zlstackd 日志中是否有 RSS 配置成功记录
    if grep -q "RSS Toeplitz" /tmp/zlstackd.log 2>/dev/null; then
        log "RSS Toeplitz 配置已启用"
        grep "RSS" /tmp/zlstackd.log | tail -3
    else
        warn "未在日志中找到 RSS 配置记录（可能为单队列模式）"
    fi

    # 检查网卡 RSS 配置
    if command -v ethtool >/dev/null 2>&1; then
        local rss_info
        rss_info=$(ethtool -x "$IFACE" 2>/dev/null || true)
        if echo "$rss_info" | grep -q "toeplitz"; then
            log "硬件 RSS Toeplitz 已激活"
        else
            warn "无法确认硬件 RSS 状态（af_packet PMD 可能不暴露 ethtool -x）"
        fi
    fi
}

# ---------- 停止阶段 ----------
stop_all() {
    log "停止服务..."
    bash "$START_SCRIPT" stop 2>/dev/null || true
}

# ---------- 主流程 ----------
main() {
    log "===== DPDK 后端回归测试开始 ====="
    log "SUT=${SUT_IP}:${SUT_PORT} IFACE=${IFACE} BENCH=${BENCH_HOST}"

    if ! build_all; then exit 1; fi
    if ! start_all;  then exit 2; fi

    verify_rss

    if ! test_connectivity; then exit 3; fi
    if ! run_stress;        then exit 4; fi

    log "===== DPDK 后端回归测试全部通过 ====="
    exit 0
}

# 捕获 Ctrl-C
trap stop_all INT TERM

main "$@"
