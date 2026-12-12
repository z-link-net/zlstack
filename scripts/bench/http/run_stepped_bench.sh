#!/usr/bin/env bash
# =============================================================================
# run_stepped_bench.sh — 自动化 5k~50k 极限阶梯压测执行器
#
# 自动按阶梯（默认 5k, 10k, 20k, 30k, 50k 并发）向 SUT 发起 6-IP 高并发压测，
# 自动汇总每档 QPS、P50/P99 延迟、错误率及 SUT 资源状态，输出对比分析表格。
#
# 用法：
#   ./scripts/bench/http/run_stepped_bench.sh                      # 默认跑 5k, 10k, 20k, 30k, 50k
#   ./scripts/bench/http/run_stepped_bench.sh 8080 15 "5000,10000,20000"  # 指定端口、时长、梯度
# =============================================================================

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"

# 环境变量动态解耦（优先加载 benchmark.env）
BENCHMARK_ENV_FILE="${BENCHMARK_ENV_FILE:-${ROOT_DIR}/scripts/benchmark.env}"
if [[ -f "${BENCHMARK_ENV_FILE}" ]]; then
    # shellcheck disable=SC1090
    source "${BENCHMARK_ENV_FILE}"
fi

PORT="${1:-${SUT_PORT:-8080}}"
DURATION="${2:-${STEPPED_DURATION:-15}}"
GRADIENTS_STR="${3:-${STEPPED_GRADIENTS:-5000,10000,20000,30000,50000}}"
COOLDOWN="${4:-${STEPPED_COOLDOWN:-5}}"
SCHEME="${BENCH_SCHEME:-${5:-http}}"
THREADS="${BENCH_THREADS:-${6:-4}}"

IFS=',' read -r -a GRADIENTS <<< "$GRADIENTS_STR"

# 颜色定义
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; BOLD='\033[1m'; NC='\033[0m'

echo -e "${CYAN}================================================================${NC}"
echo -e "${BOLD}ZLStack 自动化极限阶梯压测 (${SCHEME^^} 模式)${NC}"
echo -e "目标协议:    ${BOLD}${SCHEME}://${SUT_IP}:${PORT}/${NC}"
echo -e "每档时长:    ${BOLD}${DURATION}s${NC} (冷却时间: ${COOLDOWN}s, 线程数/wrk: ${THREADS})"
echo -e "测试阶梯:    ${BOLD}${GRADIENTS[*]}${NC}"
echo -e "${CYAN}================================================================${NC}"

declare -a RESULTS=()

for target_conns in "${GRADIENTS[@]}"; do
    # 6 个客户端 IP，计算每 IP 并发连接数
    conns_per_ip=$(( (target_conns + 5) / 6 ))
    actual_total=$(( conns_per_ip * 6 ))

    echo ""
    echo -e "${YELLOW}>>> 开始压测档位: 目标 ${target_conns} 并发 (实际: 6 IP × ${conns_per_ip} = ${actual_total} conns) <<<${NC}"

    # 调用底层的 6-IP 单端口压测引擎
    raw_output=$("${ROOT_DIR}/scripts/bench/http/run_6ip_multi_bench.sh" "$PORT" "$DURATION" "$conns_per_ip" "$THREADS" "$SCHEME" 2>&1)

    # 解析指标：优先使用结构化契约，若无则使用精确正则表达式提取，消除脆弱的 awk 列位契约
    if echo "$raw_output" | grep -q "__BENCH_METRICS__"; then
        metric_line=$(echo "$raw_output" | grep "__BENCH_METRICS__" | tail -1)
        qps=$(echo "$metric_line" | sed -n 's/.*|qps=\([^|]*\).*/\1/p')
        errs=$(echo "$metric_line" | sed -n 's/.*|errs=\([^|]*\).*/\1/p')
        sla=$(echo "$metric_line" | sed -n 's/.*|sla=\([^|]*\).*/\1/p')
    else
        qps=$(echo "$raw_output" | sed -n "s/.*Port $PORT Total 6-IP QPS:[[:space:]]*\([0-9.]*\).*/\1/p" | head -1)
        errs=$(echo "$raw_output" | sed -n "s/.*Total Errs:[[:space:]]*\([0-9]*\).*/\1/p" | head -1)
        sla=""
    fi
    qps="${qps:-0.0}"
    errs="${errs:-0}"
    p50=$(echo "$raw_output" | sed -n "s/.*P50 范围:[[:space:]]*\[\([^,\]*\).*/\1/p" | tr -d "'" | head -1)
    p99=$(echo "$raw_output" | sed -n "s/.*P99 范围:[[:space:]]*\[\([^,\]*\).*/\1/p" | tr -d "'" | head -1)
    p50="${p50:-0ms}"
    p99="${p99:-0ms}"
    if [ -z "$sla" ]; then
        if [ "$errs" = "0" ] && [ "$(echo "$qps > 0" | bc 2>/dev/null || echo 1)" = "1" ]; then
            sla="PASS"
        else
            sla="FAIL"
        fi
    fi

    echo -e "    ${GREEN}[✓ 完成]${NC} QPS: ${BOLD}${qps}${NC} | P50: ${p50} | P99: ${p99} | 错误数: ${errs} | SLA: ${sla}"
    RESULTS+=("${actual_total}|${qps}|${p50}|${p99}|${errs}|${sla}")

    sleep "$COOLDOWN"
done

echo ""
echo -e "${CYAN}================================================================================${NC}"
echo -e "${BOLD}压测全阶梯汇总报表 (Port: ${PORT})${NC}"
echo -e "${CYAN}================================================================================${NC}"
printf "%-12s | %-14s | %-12s | %-12s | %-8s | %-6s\n" "并发连接数" "聚合 QPS" "P50 延迟" "P99 延迟" "错误总数" "SLA"
echo "--------------------------------------------------------------------------------"
for res in "${RESULTS[@]}"; do
    IFS='|' read -r c q p5 p9 e s <<< "$res"
    printf "%-12s | %-14s | %-12s | %-12s | %-8s | %-6s\n" "$c" "$q" "$p5" "$p9" "$e" "$s"
done
echo -e "${CYAN}================================================================================${NC}"
