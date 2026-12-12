#!/usr/bin/env bash
# =============================================================================
# regression_gate.sh — ZLStack 性能回归基线门禁
#
# 对比最新 nightly soak 产物与 baseline.json 权威基线：
#   - QPS 下降 > 5% → 判定回归，返回非零退出码
#   - P99 恶化 > 20% → 判定回归，返回非零退出码
#   - 错误率超阈值 → 判定回归
#
# 用法：
#   ./scripts/gate/regression_gate.sh --soak-dir /tmp/zlstack-gates/nightly-soak-20261006
#   ./scripts/gate/regression_gate.sh --soak-dir <DIR> --baseline scripts/baseline.json
#   ./scripts/gate/regression_gate.sh --soak-tsv <TSV_FILE> --baseline scripts/baseline.json
#
# 退出码：0 = 门禁通过；1 = 配置错误；2 = 性能回归（阻断合并）
# =============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "${ROOT_DIR}/scripts/lib/benchmark_gate_lib.sh"

BASELINE_FILE="${ROOT_DIR}/scripts/baseline.json"
SOAK_DIR=""
SOAK_TSV=""
VERBOSE=false

# ---- 颜色 ----
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; BOLD='\033[1m'; NC='\033[0m'

usage() {
    cat <<'EOF'
用法: regression_gate.sh --soak-dir <DIR> [--baseline FILE] [--verbose] [--help]

  --soak-dir    nightly_soak.sh 产物目录
  --soak-tsv    直接指定 nightly_samples.tsv 文件（与 --soak-dir 二选一）
  --baseline    基线 JSON 文件（默认 scripts/baseline.json）
  --verbose     打印详细对比表
  --help        显示帮助
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --soak-dir) shift; SOAK_DIR="$1"; shift ;;
        --soak-tsv) shift; SOAK_TSV="$1"; shift ;;
        --baseline) shift; BASELINE_FILE="$1"; shift ;;
        --verbose) VERBOSE=true; shift ;;
        --help|-h) usage; exit 0 ;;
        *) printf 'unknown option: %s\n' "$1" >&2; usage >&2; exit 1 ;;
    esac
done

# 确定输入
if [[ -z "$SOAK_TSV" ]]; then
    [[ -n "$SOAK_DIR" ]] || { printf '需要 --soak-dir 或 --soak-tsv\n' >&2; usage >&2; exit 1; }
    SOAK_TSV="${SOAK_DIR}/nightly_samples.tsv"
fi
[[ -r "$SOAK_TSV" ]] || { printf '无法读取 soak TSV: %s\n' "$SOAK_TSV" >&2; exit 1; }
[[ -r "$BASELINE_FILE" ]] || { printf '无法读取 baseline: %s\n' "$BASELINE_FILE" >&2; exit 1; }

# ---- 从 baseline.json 提取阈值和基线数据（使用 python3 或 jq） ----
# 优先使用 python3（大部分系统可用），fallback 到 jq
parse_baseline() {
    local field="$1" level="$2"
    if command -v python3 >/dev/null 2>&1; then
        python3 -c "
import json, sys
with open('$BASELINE_FILE') as f:
    data = json.load(f)
levels = data.get('levels', {})
if '$level' in levels:
    print(levels['$level'].get('$field', ''))
else:
    sys.exit(1)
" 2>/dev/null
    elif command -v jq >/dev/null 2>&1; then
        jq -r --arg lvl "$level" --arg field "$field" '.levels[$lvl][$field] // empty' "$BASELINE_FILE" 2>/dev/null
    else
        # 纯 bash fallback：用 grep+sed 从 JSON 提取
        grep -oP "\"$level\".*?\"$field\":\s*[0-9.]+" "$BASELINE_FILE" 2>/dev/null | \
            grep -oP "\"$field\":\s*\K[0-9.]+" | head -1
    fi
}

get_threshold() {
    local field="$1"
    if command -v python3 >/dev/null 2>&1; then
        python3 -c "
import json
with open('$BASELINE_FILE') as f:
    data = json.load(f)
print(data.get('thresholds', {}).get('$field', ''))
" 2>/dev/null
    elif command -v jq >/dev/null 2>&1; then
        jq -r ".thresholds.$field // empty" "$BASELINE_FILE" 2>/dev/null
    else
        grep -oP "\"$field\":\s*[0-9.]+" "$BASELINE_FILE" 2>/dev/null | grep -oP ':\s*\K[0-9.]+' | head -1
    fi
}

# 提取基线中的所有档位
get_baseline_levels() {
    if command -v python3 >/dev/null 2>&1; then
        python3 -c "
import json
with open('$BASELINE_FILE') as f:
    data = json.load(f)
for k in sorted(data.get('levels', {}).keys(), key=int):
    print(k)
" 2>/dev/null
    elif command -v jq >/dev/null 2>&1; then
        jq -r '.levels | keys[]' "$BASELINE_FILE" 2>/dev/null | sort -n
    else
        # 纯 bash fallback
        grep -oP '"\d+":\s*\{' "$BASELINE_FILE" 2>/dev/null | grep -oP '"\K\d+' | sort -n
    fi
}

# ---- 从 soak TSV 提取每档的聚合指标（取该档所有采样的中位数 QPS 和 P99 峰值） ----
extract_soak_level() {
    local tsv_file="$1" level="$2"
    # 过滤该档位的所有采样行，提取 QPS（第5列）和 P99（第10列）
    local qps_samples p99_samples
    qps_samples=$(awk -F'\t' -v lvl="$level" 'NR > 1 && $1 == lvl { print $5 }' "$tsv_file" 2>/dev/null | sort -n)
    p99_samples=$(awk -F'\t' -v lvl="$level" 'NR > 1 && $1 == lvl { print $10 }' "$tsv_file" 2>/dev/null | sort -n)

    if [[ -z "$qps_samples" ]]; then
        return 1
    fi

    # QPS 取中位数
    local qps_median
    qps_median=$(echo "$qps_samples" | awk '
        { values[NR] = $1 }
        END {
            if (NR == 0) { print "0"; exit }
            if (NR % 2) print values[(NR + 1) / 2]
            else printf "%.2f", (values[NR / 2] + values[NR / 2 + 1]) / 2
        }
    ')

    # P99 取中位数
    local p99_median
    p99_median=$(echo "$p99_samples" | awk '
        { values[NR] = $1 }
        END {
            if (NR == 0) { print "0"; exit }
            if (NR % 2) print values[(NR + 1) / 2]
            else printf "%.2f", (values[NR / 2] + values[NR / 2 + 1]) / 2
        }
    ')

    # 错误率取最大值
    local error_rate_max
    error_rate_max=$(awk -F'\t' -v lvl="$level" 'NR > 1 && $1 == lvl { print $8 }' "$tsv_file" 2>/dev/null | sort -rn | head -1)
    [[ -z "$error_rate_max" ]] && error_rate_max=0

    printf '%s|%s|%s\n' "$qps_median" "$p99_median" "$error_rate_max"
}

# ---- 提取阈值 ----
QPS_REGRESSION_PCT=$(get_threshold "qps_regression_pct")
P99_REGRESSION_PCT=$(get_threshold "p99_regression_pct")
MAX_ERROR_RATE=$(get_threshold "max_error_rate_pct")
MIN_QPS_ABSOLUTE=$(get_threshold "min_qps_absolute")

[[ -z "$QPS_REGRESSION_PCT" ]] && QPS_REGRESSION_PCT=5.0
[[ -z "$P99_REGRESSION_PCT" ]] && P99_REGRESSION_PCT=20.0
[[ -z "$MAX_ERROR_RATE" ]] && MAX_ERROR_RATE=1.0
[[ -z "$MIN_QPS_ABSOLUTE" ]] && MIN_QPS_ABSOLUTE=100

# ---- 门禁裁决 ----
GATE_FAILED=0
GATE_REASONS=""

gate_fail() {
    local reason="$1"
    GATE_FAILED=1
    GATE_REASONS="${GATE_REASONS}${reason}\n"
    printf "${RED}[FAIL]${NC} %s\n" "$reason" >&2
}

gate_pass() {
    printf "${GREEN}[PASS]${NC} %s\n" "$1"
}

echo -e "${CYAN}=== ZLStack 性能回归基线门禁 ===${NC}"
echo "  基线文件:     ${BASELINE_FILE}"
echo "  Soak TSV:     ${SOAK_TSV}"
echo "  QPS 回归阈值: > ${QPS_REGRESSION_PCT}%"
echo "  P99 回归阈值: > ${P99_REGRESSION_PCT}%"
echo "  错误率上限:   ${MAX_ERROR_RATE}%"
echo ""

# 获取基线档位列表
mapfile -t BASELINE_LEVELS < <(get_baseline_levels)

if [[ ${#BASELINE_LEVELS[@]} -eq 0 ]]; then
    printf '无法从 baseline.json 提取档位列表\n' >&2
    exit 1
fi

echo -e "${BOLD}对比报表${NC}"
printf "%-10s | %-12s | %-12s | %-10s | %-10s | %-10s | %-8s\n" \
    "档位" "基线QPS" "实测QPS" "QPS变化" "基线P99" "实测P99" "判定"
echo "--------------------------------------------------------------------------------"

for level in "${BASELINE_LEVELS[@]}"; do
    baseline_qps=$(parse_baseline "qps" "$level")
    baseline_p99=$(parse_baseline "p99_ms" "$level")

    # 从 soak TSV 提取实测数据
    soak_data=$(extract_soak_level "$SOAK_TSV" "$level" 2>/dev/null || true)
    if [[ -z "$soak_data" ]]; then
        printf "%-10s | %-12s | %-12s | %-10s | %-10s | %-10s | %-8s\n" \
            "$level" "${baseline_qps:-N/A}" "N/A" "—" "${baseline_p99:-N/A}ms" "N/A" "SKIP"
        continue
    fi

    IFS='|' read -r soak_qps soak_p99 soak_error_rate <<< "$soak_data"

    [[ -z "$baseline_qps" ]] && continue
    [[ -z "$baseline_p99" ]] && continue

    # 计算变化百分比
    qps_change_pct=$(awk -v actual="$soak_qps" -v baseline="$baseline_qps" \
        'BEGIN { if (baseline == 0) print "0"; else printf "%.2f", (actual - baseline) * 100 / baseline }')
    p99_change_pct=$(awk -v actual="$soak_p99" -v baseline="$baseline_p99" \
        'BEGIN { if (baseline == 0) print "0"; else printf "%.2f", (actual - baseline) * 100 / baseline }')

    # 判定
    local_judge="PASS"

    # QPS 下降超过阈值
    if awk -v c="$qps_change_pct" -v t="$QPS_REGRESSION_PCT" 'BEGIN { exit !(c < -t) }'; then
        gate_fail "档位 ${level}: QPS 回归 ${qps_change_pct}% (基线 ${baseline_qps} → 实测 ${soak_qps})"
        local_judge="FAIL"
    fi

    # QPS 绝对值低于下限
    if awk -v q="$soak_qps" -v m="$MIN_QPS_ABSOLUTE" 'BEGIN { exit !(q < m) }'; then
        gate_fail "档位 ${level}: QPS 绝对值 ${soak_qps} 低于下限 ${MIN_QPS_ABSOLUTE}"
        local_judge="FAIL"
    fi

    # P99 恶化超过阈值
    if awk -v c="$p99_change_pct" -v t="$P99_REGRESSION_PCT" 'BEGIN { exit !(c > t) }'; then
        gate_fail "档位 ${level}: P99 恶化 ${p99_change_pct}% (基线 ${baseline_p99}ms → 实测 ${soak_p99}ms)"
        local_judge="FAIL"
    fi

    # 错误率超限
    if awk -v e="$soak_error_rate" -v m="$MAX_ERROR_RATE" 'BEGIN { exit !(e > m) }'; then
        gate_fail "档位 ${level}: 错误率 ${soak_error_rate}% 超限 ${MAX_ERROR_RATE}%"
        local_judge="FAIL"
    fi

    # 显示对比行
    qps_sign=""
    if awk -v c="$qps_change_pct" 'BEGIN { exit !(c >= 0) }'; then
        qps_sign="+"
    fi
    p99_sign=""
    if awk -v c="$p99_change_pct" 'BEGIN { exit !(c >= 0) }'; then
        p99_sign="+"
    fi

    judge_color="$GREEN"
    [[ "$local_judge" == "FAIL" ]] && judge_color="$RED"

    printf "%-10s | %-12s | %-12s | %s%-9s | %-10s | %-10s | ${judge_color}%-8s${NC}\n" \
        "$level" "$baseline_qps" "$soak_qps" "$qps_sign" "${qps_change_pct}%" \
        "${baseline_p99}ms" "${soak_p99}ms" "$local_judge"

    [[ "$local_judge" == "PASS" ]] && gate_pass "档位 ${level}: QPS=${soak_qps} P99=${soak_p99}ms"
done

echo "--------------------------------------------------------------------------------"

# ---- 生命周期不变量检查 ----
echo ""
echo -e "${BOLD}生命周期不变量检查${NC}"

# 检查 soak TSV 中最后的 live / close_pending_gc 是否为 0
final_live=$(awk -F'\t' 'NR > 1 { live=$13; pending=$14 } END { print live+0 }' "$SOAK_TSV" 2>/dev/null || echo -1)
final_pending=$(awk -F'\t' 'NR > 1 { live=$13; pending=$14 } END { print pending+0 }' "$SOAK_TSV" 2>/dev/null || echo -1)

if [[ "$final_live" != "0" ]]; then
    gate_fail "生命周期不变量: live=${final_live} (必须为 0)"
else
    gate_pass "生命周期不变量: live=0"
fi

if [[ "$final_pending" != "0" ]]; then
    gate_fail "生命周期不变量: close_pending_gc=${final_pending} (必须为 0)"
else
    gate_pass "生命周期不变量: close_pending_gc=0"
fi

# ---- 最终裁决 ----
echo ""
if [[ "$GATE_FAILED" -ne 0 ]]; then
    echo -e "${RED}${BOLD}=== 门禁未通过 — 性能回归，阻断合并 ===${NC}"
    echo -e "${RED}失败原因:${NC}"
    printf '%b' "$GATE_REASONS" | while IFS= read -r line; do
        [[ -n "$line" ]] && printf "${RED}  - %s${NC}\n" "$line"
    done
    exit 2
else
    echo -e "${GREEN}${BOLD}=== 门禁通过 — 性能无回归 ===${NC}"
    exit 0
fi
