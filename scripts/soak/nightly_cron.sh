#!/usr/bin/env bash
# =============================================================================
# nightly_cron.sh — ZLStack 夜间长稳 CI cron 调度入口
#
# 设计为 crontab 条目调用：
#   0 2 * * * /opt/zlstack/scripts/soak/nightly_cron.sh >> /var/log/zlstack-nightly.log 2>&1
#
# 流程：
#   1. zig build test（编译验证 + 单元测试）
#   2. nightly_soak.sh（4h 阶梯压测 + 每分钟采样）
#   3. regression_gate.sh（基线对比门禁）
#   4. 汇总报告 + 产物归档
#
# 退出码：0 = 全绿；非零 = 有失败步骤
# =============================================================================

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "${ROOT_DIR}/scripts/lib/benchmark_gate_lib.sh"

RUN_DATE=$(date -u +%Y%m%d)
RUN_TS=$(date -u +%Y%m%dT%H%M%SZ)
ARTIFACT_ROOT="${ARTIFACT_ROOT:-/tmp/zlstack-gates}"
NIGHTLY_ROOT="${ARTIFACT_ROOT}/nightly-${RUN_DATE}"
LOG_FILE="${NIGHTLY_ROOT}/cron_${RUN_TS}.log"

mkdir -p "$NIGHTLY_ROOT"

exec > >(tee -a "$LOG_FILE") 2>&1

echo "================================================================"
echo "ZLStack Nightly CI — ${RUN_TS}"
echo "================================================================"

OVERALL_RC=0
STAGES_PASSED=0
STAGES_FAILED=0

run_stage() {
    local stage_name="$1"
    shift
    local stage_start
    stage_start=$(date +%s)
    echo ""
    echo "--- [Stage] $stage_name ---"
    if "$@"; then
        local elapsed=$(( $(date +%s) - stage_start ))
        echo "--- [Stage] $stage_name: PASS (${elapsed}s) ---"
        STAGES_PASSED=$((STAGES_PASSED + 1))
    else
        local rc=$?
        local elapsed=$(( $(date +%s) - stage_start ))
        echo "--- [Stage] $stage_name: FAIL (rc=${rc}, ${elapsed}s) ---"
        STAGES_FAILED=$((STAGES_FAILED + 1))
        OVERALL_RC=$rc
    fi
    return 0  # 不因单个 stage 失败而中止后续 stage
}

# ---- Stage 1: 编译 + 单元测试 ----
run_stage "build_test" bash -c "cd '${ROOT_DIR}' && zig build test"

# ---- Stage 2: 夜间阶梯压测 ----
# 仅在 build test 通过时执行（避免编译错误浪费 4h）
if [[ $OVERALL_RC -eq 0 ]]; then
    run_stage "nightly_soak" bash -c "'${ROOT_DIR}/scripts/soak/nightly_soak.sh' --output '${NIGHTLY_ROOT}/soak'"
else
    echo "--- [Stage] nightly_soak: SKIP (build_test failed) ---"
    STAGES_FAILED=$((STAGES_FAILED + 1))
fi

# ---- Stage 3: 基线对比门禁 ----
if [[ -f "${NIGHTLY_ROOT}/soak/nightly_samples.tsv" ]]; then
    run_stage "regression_gate" bash -c "'${ROOT_DIR}/scripts/gate/regression_gate.sh' --soak-dir '${NIGHTLY_ROOT}/soak' --verbose"
else
    echo "--- [Stage] regression_gate: SKIP (no soak TSV) ---"
    STAGES_FAILED=$((STAGES_FAILED + 1))
fi

# ---- 汇总报告 ----
echo ""
echo "================================================================"
echo "ZLStack Nightly CI 汇总 — ${RUN_DATE}"
echo "================================================================"
echo "  通过: ${STAGES_PASSED}"
echo "  失败: ${STAGES_FAILED}"
echo "  退出码: ${OVERALL_RC}"
echo "  产物目录: ${NIGHTLY_ROOT}"
echo "  日志文件: ${LOG_FILE}"

if [[ $OVERALL_RC -ne 0 ]]; then
    echo ""
    echo "门禁未通过 — 请检查以下文件："
    echo "  1. ${LOG_FILE}"
    echo "  2. ${NIGHTLY_ROOT}/soak/nightly_samples.tsv"
    echo "  3. ${NIGHTLY_ROOT}/soak/run_metadata.txt"
    echo ""
    echo "对比基线:"
    echo "  ${ROOT_DIR}/scripts/baseline.json"
fi

# ---- 产物归档（保留最近 30 天） ----
find "$ARTIFACT_ROOT" -maxdepth 1 -name "nightly-*" -type d -mtime +30 -exec rm -rf {} \; 2>/dev/null || true

exit $OVERALL_RC
