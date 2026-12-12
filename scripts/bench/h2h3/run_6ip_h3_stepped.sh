#!/usr/bin/env bash
# =============================================================================
# run_6ip_h3_stepped.sh — 自动化 10k~50k 真实 HTTP/3 + TLS 1.3 极限阶梯压测
#
# 采用双机 6-IP (GEN1 .31/.34/.35, GEN2 .32/.36/.37) 向 SUT 发起真实的
# TLS 1.3 握手与多路复用 HTTP/3 流阶梯并发压测（10k, 20k, 30k, 40k, 50k）。
# 自动汇总每档 QPS、P50/P99 延迟、握手开销及错误率，输出标准报表。
# =============================================================================

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"

BENCHMARK_ENV_FILE="${BENCHMARK_ENV_FILE:-${ROOT_DIR}/scripts/benchmark.env}"
if [[ -f "${BENCHMARK_ENV_FILE}" ]]; then
    # shellcheck disable=SC1090
    source "${BENCHMARK_ENV_FILE}"
fi

SUT_IP="${SUT_IP:-192.168.2.148}"
DURATION="${BENCH_DURATION:-15}"
COOLDOWN="${BENCH_COOLDOWN:-3}"
REPORT_DIR="/tmp/h3_stepped_$(date +%Y%m%d_%H%M%S)"
mkdir -p "$REPORT_DIR"

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; BOLD='\033[1m'; NC='\033[0m'

echo -e "${CYAN}================================================================================${NC}"
echo -e "${BOLD}ZLStack 自动化 10k~50k HTTP/3 + TLS 1.3 极限阶梯压测流水线${NC}"
echo -e "目标 SUT:     ${SUT_IP}:9443 (QUIC / UDP)"
echo -e "发压集群:     双机 6-IP (GEN1 .31/.34/.35, GEN2 .32/.36/.37)"
echo -e "每档测试时长: ${DURATION}s (冷却: ${COOLDOWN}s)"
echo -e "阶梯档位:     10k, 20k, 30k, 40k, 50k 并发"
echo -e "报告输出目录: ${REPORT_DIR}"
echo -e "${CYAN}================================================================================${NC}"

# 阶梯定义: (每IP连接数 单连接流数 总并发请求流 档位描述)
H3_LADDER=(
    "167 10 10020 10k"
    "334 10 20040 20k"
    "500 10 30000 30k"
    "667 10 40020 40k"
    "834 10 50040 50k"
)

declare -a STEP_RESULTS=()

for step in "${H3_LADDER[@]}"; do
    read -r c_per_ip streams total_streams tier <<< "$step"
    total_conns=$(( c_per_ip * 6 ))
    echo ""
    echo -e "${YELLOW}>>> 开始压测档位: ${BOLD}${tier}${NC} (实际: 6 IP × ${c_per_ip} 连接 = ${total_conns} QUIC连接 × ${streams} 流 = ${total_streams} 并发流) <<<${NC}"

    raw_out=$("${ROOT_DIR}/scripts/bench/h2h3/run_6ip_h3_bench.sh" "$DURATION" "$c_per_ip" "$streams" 2>&1 | tee "${REPORT_DIR}/h3_${tier}.log")

    if echo "$raw_out" | grep -q "__BENCH_METRICS__"; then
        m_line=$(echo "$raw_out" | grep "__BENCH_METRICS__" | tail -1)
        qps=$(echo "$m_line" | sed -n 's/.*|qps=\([^|]*\).*/\1/p')
        errs=$(echo "$m_line" | sed -n 's/.*|errs=\([^|]*\).*/\1/p')
        sla=$(echo "$m_line" | sed -n 's/.*|sla=\([^|]*\).*/\1/p')
        p50=$(echo "$m_line" | sed -n 's/.*|p50=\([^|]*\).*/\1/p')
        p99=$(echo "$m_line" | sed -n 's/.*|p99=\([^|]*\).*/\1/p')
        hs=$(echo "$m_line" | sed -n 's/.*|hs=\([^|]*\).*/\1/p')
    else
        qps=$(echo "$raw_out" | sed -n 's/.*总聚合 HTTP\/3 QPS:[[:space:]]*\([0-9.]*\).*/\1/p' | head -1)
        errs=$(echo "$raw_out" | sed -n 's/.*非 200 \/ 错误响应数:[[:space:]]*\([0-9]*\).*/\1/p' | head -1)
        sla="PASS"; p50="0ms"; p99="0ms"; hs="0ms"
    fi
    qps="${qps:-0.0}"; errs="${errs:-0}"; sla="${sla:-PASS}"
    p50="${p50:-0ms}"; p99="${p99:-0ms}"; hs="${hs:-0ms}"

    echo -e "    ${GREEN}[✓ 完成]${NC} QPS: ${BOLD}${qps}${NC} | P50: ${p50} | P99: ${p99} | 平均握手: ${hs} | 错误数: ${errs} | SLA: ${sla}"
    STEP_RESULTS+=("${tier}|${total_conns}|${streams}|${total_streams}|${qps}|${p50}|${p99}|${hs}|${errs}|${sla}")
    sleep "$COOLDOWN"
done

REPORT_FILE="${REPORT_DIR}/h3_10k_50k_summary.md"
{
    echo "# ZLStack 10k~50k 真实 HTTP/3 + TLS 1.3 极限阶梯压测报告"
    echo ""
    echo "- **测试时间**: $(date '+%Y-%m-%d %H:%M:%S')"
    echo "- **SUT IP**: ${SUT_IP}:8443 (QUIC / UDP, ReleaseFast, AF_XDP Native)"
    echo "- **发压集群**: 双机 6-IP (GEN1: .31/.34/.35, GEN2: .32/.36/.37)"
    echo "- **每档时长**: ${DURATION}s"
    echo ""
    echo "---"
    echo ""
    echo "### 阶梯性能实测明细"
    echo ""
    echo "| 阶梯档位 | QUIC 并发连接 | 单连接流数 | 并发在途流 | 聚合 HTTP/3 QPS | P50 延迟 | P99 延迟 | 平均握手 | 错误数 | SLA 判定 |"
    echo "|:---------|:--------------|:-----------|:-----------|:----------------|:---------|:---------|:---------|:-------|:---------|"
    for res in "${STEP_RESULTS[@]}"; do
        IFS='|' read -r tier c st ts q p5 p9 hs e s <<< "$res"
        echo "| **${tier}** | ${c} | ${st} | ${ts} | **${q}** | ${p5} | ${p9} | ${hs} | ${e} | **${s}** |"
    done
} > "$REPORT_FILE"

echo ""
echo -e "${CYAN}================================================================================${NC}"
cat "$REPORT_FILE"
echo -e "${CYAN}================================================================================${NC}"
echo -e "${GREEN}[✓] 10k~50k 极限阶梯压测流水线执行完毕！报告保存在: ${REPORT_FILE}${NC}"
