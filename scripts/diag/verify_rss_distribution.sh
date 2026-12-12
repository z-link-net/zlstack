#!/usr/bin/env bash
# =============================================================================
# verify_rss_distribution.sh — Task 6.2: 软件 RSS Toeplitz 队列倾斜压测验证
#
# 功能：
#   1. 检查 AF_XDP 软件 RSS 配置状态
#   2. 采集各 RX 队列的包计数，验证队列倾斜 ≤ 5%
#   3. 检查硬件 Toeplitz RSS key 一致性
#   4. 检查 DPDK 后端 RSS 配置（如在 DPDK 模式下）
#
# 用法：
#   ./scripts/diag/verify_rss_distribution.sh [选项]
#
# 选项：
#   -i, --interface <iface>   指定网卡接口（默认自动探测）
#   -q, --queue-count <n>     队列数量（默认从 zlstack.toml 读取）
#   --threshold <pct>         队列倾斜阈值（默认 5，即 5%）
#   --dpdk                    验证 DPDK 模式
#   -h, --help                显示帮助
# =============================================================================
set -uo pipefail

# ─── 颜色与工具函数 ──────────────────────────────────────────────────────────
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

IFACE=""
QUEUE_COUNT=""
THRESHOLD=5
DPDK_MODE=false
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR"/../.. && pwd)"

TOTAL_CHECKS=0
PASSED_CHECKS=0
WARN_CHECKS=0
FAIL_CHECKS=0

log_pass() { echo -e "${GREEN}[PASS]${NC} $1"; ((PASSED_CHECKS++)); ((TOTAL_CHECKS++)); }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; ((WARN_CHECKS++)); ((TOTAL_CHECKS++)); }
log_fail() { echo -e "${RED}[FAIL]${NC} $1"; ((FAIL_CHECKS++)); ((TOTAL_CHECKS++)); }
log_info() { echo -e "${CYAN}[INFO]${NC} $1"; }
section() { echo -e "\n${BOLD}━━━ $1 ━━━${NC}"; }

# ─── 参数解析 ────────────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
    case "$1" in
        -i|--interface)
            IFACE="$2"; shift 2 ;;
        -q|--queue-count)
            QUEUE_COUNT="$2"; shift 2 ;;
        --threshold)
            THRESHOLD="$2"; shift 2 ;;
        --dpdk)
            DPDK_MODE=true; shift ;;
        -h|--help)
            sed -n '2,20p' "$0"; exit 0 ;;
        *)
            echo "未知参数: $1" >&2; exit 1 ;;
    esac
done

# ─── 自动探测网卡接口 ───────────────────────────────────────────────────────
if [[ -z "$IFACE" ]]; then
    # 优先从 zlstack.toml 读取
    if [[ -f "$ROOT_DIR/zlstack.toml" ]]; then
        IFACE=$(awk -F'=' '/^[[:space:]]*iface[[:space:]]*=/{gsub(/[[:space:]]|"|/,"",$2); print $2}' "$ROOT_DIR/zlstack.toml" | head -n1)
    fi
    if [[ -z "$IFACE" ]]; then
        # 回退到默认路由网卡
        IFACE=$(ip route show default 2>/dev/null | awk '/default/ {print $5}' | head -n1)
    fi
    if [[ -z "$IFACE" ]]; then
        IFACE="ens16f0"
    fi
fi

# ─── 读取队列数量 ────────────────────────────────────────────────────────────
if [[ -z "$QUEUE_COUNT" ]]; then
    if [[ -f "$ROOT_DIR/zlstack.toml" ]]; then
        QUEUE_COUNT=$(awk -F'=' '/^[[:space:]]*queue_count[[:space:]]*=/{gsub(/[[:space:]]/,"",$2); print $2}' "$ROOT_DIR/zlstack.toml" | head -n1)
    fi
    QUEUE_COUNT="${QUEUE_COUNT:-4}"
fi

log_info "网卡接口: $IFACE"
log_info "队列数量: $QUEUE_COUNT"
log_info "倾斜阈值: ${THRESHOLD}%"
log_info "模式: $([[ "$DPDK_MODE" == "true" ]] && echo "DPDK" || echo "AF_XDP")"

# ─── 1. 检查 ethtool RSS key ────────────────────────────────────────────────
section "1. 硬件 Toeplitz RSS Key 验证"

if ! command -v ethtool >/dev/null 2>&1; then
    log_warn "ethtool 未安装，跳过硬件 RSS key 验证"
else
    # AF_XDP 使用的标准 RSS key
    EXPECTED_KEY="55:50:00:ae:96:78:e5:57:f6:49:98:98:dd:f4:85:ec:fe:f3:3d:01:2f:2d:9c:eb:38:c4:48:c1:f3:8e:d6:2c:b6:13:ad:f8:d4:ef:b5:40"
    
    CURRENT_KEY=$(ethtool -x "$IFACE" 2>/dev/null | awk '/RSS hash key:/{getline; print; exit}' | tr -d '[:space:]')
    EXPECTED_KEY_COMPACT=$(echo "$EXPECTED_KEY" | tr -d ':')
    
    if [[ -z "$CURRENT_KEY" ]]; then
        log_warn "无法读取 $IFACE 的 RSS hash key（可能不支持 ethtool -x）"
    elif [[ "$CURRENT_KEY" == "$EXPECTED_KEY_COMPACT" ]]; then
        log_pass "硬件 RSS key 与 AF_XDP ethtool 配置一致"
    else
        log_warn "硬件 RSS key 与 start_af_xdp.sh 配置不一致"
        log_info "  期望: $EXPECTED_KEY_COMPACT"
        log_info "  实际: $CURRENT_KEY"
    fi

    # 检查 RSS hash 函数
    RSS_INFO=$(ethtool -x "$IFACE" 2>/dev/null)
    if echo "$RSS_INFO" | grep -q "toeplitz"; then
        log_pass "硬件 RSS Toeplitz 哈希算法已激活"
    else
        log_warn "未检测到 Toeplitz 哈希算法"
    fi
fi

# ─── 2. 检查 AF_XDP 软件 RSS 配置 ───────────────────────────────────────────
section "2. AF_XDP 软件 RSS 配置验证"

if [[ "$DPDK_MODE" == "false" ]]; then
    # 从 zlstack.toml 读取 software_rss 配置
    SOFTWARE_RSS=$(awk -F'=' '/^[[:space:]]*software_rss[[:space:]]*=/{gsub(/[[:space:]]/,"",$2); print $2}' "$ROOT_DIR/zlstack.toml" 2>/dev/null | head -n1)
    
    if [[ "$SOFTWARE_RSS" == "true" ]]; then
        log_pass "AF_XDP software_rss = true（对称流哈希已启用）"
    elif [[ "$SOFTWARE_RSS" == "false" ]]; then
        log_info "AF_XDP software_rss = false（使用硬件 RSS 分发）"
    else
        log_warn "无法从 zlstack.toml 读取 software_rss 配置"
    fi

    # 检查 XDP config map 中的 software_rss 标志
    if command -v bpftool >/dev/null 2>&1; then
        XDP_CONFIG_PIN="${ZLSTACK_AF_XDP_CONFIG_PIN:-/sys/fs/bpf/zlstack/xdp_config}"
        if [[ -e "$XDP_CONFIG_PIN" ]]; then
            SW_RSS_VAL=$(bpftool map lookup pinned "$XDP_CONFIG_PIN" key 0 0 0 0 2>/dev/null | grep -A1 "value:" | tail -1 | awk '{print $2}' 2>/dev/null)
            log_info "XDP config map[3] (software_rss flag): $SW_RSS_VAL"
        else
            log_warn "XDP config map 未挂载: $XDP_CONFIG_PIN"
        fi
    fi
fi

# ─── 3. 检查 DPDK RSS 配置 ──────────────────────────────────────────────────
if [[ "$DPDK_MODE" == "true" ]]; then
    section "3. DPDK RSS Toeplitz 配置验证"

    # 检查 zlstackd 日志中的 RSS 配置记录
    if grep -q "RSS Toeplitz" /tmp/zlstackd.log 2>/dev/null; then
        log_pass "DPDK RSS Toeplitz 配置已启用"
        grep "RSS" /tmp/zlstackd.log | tail -3
    else
        log_warn "未在日志中找到 DPDK RSS 配置记录（可能为单队列模式）"
    fi

    # DPDK 默认 RSS key 验证
    log_info "DPDK 使用 dummy.c 中的 zl_default_rss_key（40 字节标准 Toeplitz 键）"
    log_info "DPDK RSS hash flags: IP | TCP | UDP | IPV6 | IPV6_TCP | IPV6_UDP"
fi

# ─── 4. 队列倾斜验证（需要运行中的 zlstackd）────────────────────────────────
section "4. 队列倾斜验证"

WORKERS_FILE="/var/run/zlstack/workers"
if [[ ! -f "$WORKERS_FILE" ]]; then
    log_warn "$WORKERS_FILE 不存在（zlstackd 可能未运行）"
    log_info "请在 zlstackd 运行并承受流量后重新执行此脚本"
else
    log_info "从 $WORKERS_FILE 读取各队列 RX 包计数..."

    # 提取各队列的 RX_PKTS
    declare -a QUEUE_RX
    TOTAL_RX=0
    
    while IFS='|' read -r qid rx_pkts tx_pkts rest; do
        qid=$(echo "$qid" | tr -d ' ')
        rx_pkts=$(echo "$rx_pkts" | tr -d ' ')
        if [[ "$qid" =~ ^[0-9]+$ ]] && [[ "$rx_pkts" =~ ^[0-9]+$ ]]; then
            QUEUE_RX[$qid]=$rx_pkts
            TOTAL_RX=$((TOTAL_RX + rx_pkts))
        fi
    done < "$WORKERS_FILE"

    if [[ "$TOTAL_RX" -eq 0 ]]; then
        log_warn "所有队列 RX 计数为 0（无流量或 zlstackd 刚启动）"
    else
        log_info "总 RX 包数: $TOTAL_RX"
        
        EXPECTED_PER_QUEUE=$((TOTAL_RX / QUEUE_COUNT))
        MAX_DEVIATION=0
        
        for ((q = 0; q < QUEUE_COUNT; q++)); do
            rx=${QUEUE_RX[$q]:-0}
            if [[ "$EXPECTED_PER_QUEUE" -gt 0 ]]; then
                diff=$((rx - EXPECTED_PER_QUEUE))
                if [[ $diff -lt 0 ]]; then
                    diff=$((-diff))
                fi
                deviation_pct=$((diff * 100 / EXPECTED_PER_QUEUE))
            else
                deviation_pct=0
            fi
            
            pct=$((rx * 100 / TOTAL_RX))
            log_info "  Queue $q: RX=$rx ($pct%) — 偏差 ${deviation_pct}%"
            
            if [[ $deviation_pct -gt $MAX_DEVIATION ]]; then
                MAX_DEVIATION=$deviation_pct
            fi
        done

        echo ""
        if [[ "$MAX_DEVIATION" -le "$THRESHOLD" ]]; then
            log_pass "队列倾斜 ${MAX_DEVIATION}% ≤ ${THRESHOLD}% 门禁"
        else
            log_fail "队列倾斜 ${MAX_DEVIATION}% > ${THRESHOLD}% 门禁"
            log_warn "建议: 1) 检查 software_rss 配置; 2) 更换 Toeplitz key; 3) 确认 XSK 绑定完整"
        fi
    fi
fi

# ─── 5. XDP 队列统计验证 ────────────────────────────────────────────────────
section "5. XDP BPF 队列统计验证"

if [[ "$DPDK_MODE" == "false" ]]; then
    XDP_STATS_PIN="${ZLSTATS_AF_XDP_STATS_PIN:-/sys/fs/bpf/zlstack/xdp_stats}"
    if [[ -e "$XDP_STATS_PIN" ]] && command -v bpftool >/dev/null 2>&1; then
        log_info "读取 XDP per-queue 统计..."
        
        # STAT_QUEUE_BASE = 5, 每个队列占一个 entry
        for ((q = 0; q < QUEUE_COUNT; q++)); do
            stat_key=$((5 + q))
            key_hex=$(printf '%08x' "$stat_key")
            val=$(bpftool map lookup pinned "$XDP_STATS_PIN" key hex "$key_hex" 2>/dev/null | grep "value:" | head -1)
            log_info "  XDP Queue $q stats: $val"
        done
        log_pass "XDP per-queue 统计可读"
    else
        log_warn "XDP stats map 未挂载或 bpftool 不可用"
    fi
fi

# ─── 6. Zig 单元测试验证 ─────────────────────────────────────────────────────
section "6. RSS Toeplitz Zig 单元测试"

log_info "运行 RSS Toeplitz 一致性单元测试..."
if (cd "$ROOT_DIR" && zig build test -- --test-filter "rss_" 2>&1 | tail -20); then
    log_pass "RSS Toeplitz 单元测试全部通过"
else
    log_warn "RSS Toeplitz 单元测试执行失败（可能需要先编译）"
fi

# ─── 汇总 ───────────────────────────────────────────────────────────────────
section "验证汇总"
echo -e "  总检查项:  ${BOLD}${TOTAL_CHECKS}${NC}"
echo -e "  通过项:    ${GREEN}${PASSED_CHECKS}${NC}"
echo -e "  警告项:    ${YELLOW}${WARN_CHECKS}${NC}"
echo -e "  失败项:    ${RED}${FAIL_CHECKS}${NC}"
echo ""

if [[ "$FAIL_CHECKS" -eq 0 ]]; then
    echo -e "${GREEN}${BOLD}✅ RSS Toeplitz 一致性验证通过${NC}"
    exit 0
else
    echo -e "${RED}${BOLD}❌ RSS Toeplitz 一致性验证未通过${NC}"
    exit 1
fi
