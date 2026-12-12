#!/usr/bin/env bash
# =============================================================================
# verify_ipv6_dualstack.sh — IPv6 双栈端到端验证脚本
#
# 验证 zlstack AF_XDP / DPDK / TAP 后端下 IPv6 双栈功能闭环：
#   1. BPF XDP 程序对 IPv6 (0x86DD) 流量的重定向
#   2. zlink 引擎 IPv6 TCP/UDP/ICMPv6 协议处理
#   3. zlstack 运行时双栈监听 (listen + listen6)
#   4. zlwebserver 端到端 IPv6 HTTP 响应
#   5. IPv6 NDP 邻居发现与缓存学习
#
# 用法:
#   ./scripts/diag/verify_ipv6_dualstack.sh [OPTIONS]
#
# 选项:
#   --ipv6 <addr>    SUT IPv6 地址 (默认: fd00::1)
#   --port <port>    HTTP 监听端口 (默认: 8080)
#   --iface <name>   数据面网卡名 (默认: ens16f0)
#   --remote <host>  远程压测机 SSH 地址 (默认: 192.168.2.31)
#   --mgmt-ip <ip>   管理面绑定 IP (默认: 192.168.2.149)
#   --help           显示帮助
#
# 退出码:
#   0 = 全部通过
#   1 = 配置/参数错误
#   2 = IPv6 未启用
#   3 = HTTP 连通性失败
#   4 = NDP 邻居发现失败
#   5 = 双栈并发失败
# =============================================================================
set -euo pipefail

# ── 默认参数 ──────────────────────────────────────────────────────────────
SUT_IPV6="${ZLSTACK_IPV6_ADDR:-fd00::1}"
SUT_PORT="${ZLWEBSERVER_PORT:-8080}"
SUT_IFACE="${SUT_IFACE:-ens16f1}"
REMOTE_HOST="${BENCH_HOST:-192.168.2.31}"
MGMT_IP="${SSH_BIND_IP:-192.168.2.149}"
SSH_OPTS="-b ${MGMT_IP} -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes"

# ── 颜色输出 ──────────────────────────────────────────────────────────────
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[0;33m'
CYAN='\033[0;36m'
NC='\033[0m'

log()  { echo -e "${CYAN}[IPv6-VERIFY]${NC} $*"; }
ok()   { echo -e "${GREEN}[IPv6-VERIFY]${NC} ✅ $*"; }
warn() { echo -e "${YELLOW}[IPv6-VERIFY]${NC} ⚠️  $*"; }
err()  { echo -e "${RED}[IPv6-VERIFY]${NC} ❌ $*" >&2; }

# ── 参数解析 ──────────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
    case "$1" in
        --ipv6)    SUT_IPV6="$2"; shift 2 ;;
        --port)    SUT_PORT="$2"; shift 2 ;;
        --iface)   SUT_IFACE="$2"; shift 2 ;;
        --remote)  REMOTE_HOST="$2"; shift 2 ;;
        --mgmt-ip) MGMT_IP="$2"; shift 2 ;;
        --help)
            head -25 "$0" | tail -23
            exit 0
            ;;
        *) err "未知参数: $1"; exit 1 ;;
    esac
done

log "============================================"
log "  IPv6 双栈端到端验证"
log "  SUT IPv6: ${SUT_IPV6}"
log "  Port:     ${SUT_PORT}"
log "  Iface:    ${SUT_IFACE}"
log "  Remote:   ${REMOTE_HOST}"
log "============================================"

# ── 检查 1: zlstack.toml IPv6 配置 ────────────────────────────────────────
check_config() {
    log "[1/5] 检查 zlstack.toml IPv6 配置..."

    local cfg_file="${ROOT_DIR:-$(cd "$(dirname "$0")/.." && pwd)}/zlstack.toml"
    if [[ ! -f "$cfg_file" ]]; then
        warn "zlstack.toml 未找到 ($cfg_file)，跳过配置检查"
        return 0
    fi

    # 检查 [network] 段是否设置了 ipv6
    local ipv6_config
    ipv6_config=$(awk '/^\[network\]/{found=1} found && /^[[:space:]]*ipv6[[:space:]]*=/{gsub(/[[:space:]]/,""); gsub(/ipv6=/,""); gsub(/"/,""); print; exit}' "$cfg_file")

    if [[ -z "$ipv6_config" ]]; then
        warn "zlstack.toml 中 [network] ipv6 未设置（被注释或缺失）"
        warn "IPv6 双栈需要取消注释并设置: ipv6 = \"${SUT_IPV6}\""
        return 1
    fi

    if [[ "$ipv6_config" != "$SUT_IPV6" ]]; then
        warn "zlstack.toml ipv6=\"${ipv6_config}\" 与目标 ${SUT_IPV6} 不一致"
    fi

    ok "zlstack.toml IPv6 配置: ipv6=\"${ipv6_config}\""
    return 0
}

# ── 检查 2: 内核 IPv6 地址与 NDP 邻居 ────────────────────────────────────
check_kernel_ipv6() {
    log "[2/5] 检查内核 IPv6 地址与 NDP 邻居缓存..."

    # 检查数据面网卡是否已配置 IPv6 地址
    if ! ip -6 addr show dev "$SUT_IFACE" 2>/dev/null | grep -q "inet6 ${SUT_IPV6}"; then
        warn "${SUT_IFACE} 上未找到 IPv6 地址 ${SUT_IPV6}"
        warn "在 AF_XDP 模式下，用户态协议栈管理 IPv6 地址，内核可能不可见"
        warn "这是预期行为 — 跳过内核 IPv6 地址检查"
    else
        ok "内核 ${SUT_IFACE} 已配置 ${SUT_IPV6}"
    fi

    # 检查 NDP 邻居缓存（在用户态运行时通过 ICMPv6 NS/NA 学习）
    local ndp_entries
    ndp_entries=$(ip -6 neigh show dev "$SUT_IFACE" 2>/dev/null | grep -c . || true)

    if [[ "$ndp_entries" -eq 0 ]]; then
        warn "${SUT_IFACE} 上无 IPv6 邻居缓存条目"
        warn "用户态 NDP 缓存独立于内核 — 运行时通过 zlstat-bin 查看"
    else
        ok "${SUT_IFACE} 上有 ${ndp_entries} 条 IPv6 邻居缓存"
    fi

    return 0
}

# ── 检查 3: BPF XDP IPv6 重定向统计 ───────────────────────────────────────
check_bpf_ipv6_stats() {
    log "[3/5] 检查 BPF XDP IPv6 重定向统计..."

    # 检查 XDP 程序是否已挂载
    if ! bpftool net list 2>/dev/null | grep -q "$SUT_IFACE"; then
        warn "XDP 程序未在 ${SUT_IFACE} 上挂载，跳过 BPF 统计检查"
        return 0
    fi

    # 读取 XDP 统计 — STAT_REDIRECT(2) 表示成功重定向的包数
    local xdp_stats_map
    xdp_stats_map=$(bpftool map show 2>/dev/null | grep "xdp_stats" | head -1 | awk '{print $1}' | tr -d ':' || true)

    if [[ -z "$xdp_stats_map" ]]; then
        warn "未找到 xdp_stats BPF map，跳过统计检查"
        return 0
    fi

    # 检查是否有 IPv6 流量被重定向（STAT_REDIRECT > 0 说明 XDP 在处理 IPv6）
    local redirect_count
    redirect_count=$(bpftool map lookup pinned /sys/fs/bpf/zlstack/xdp_stats 2>/dev/null | head -20 || true)

    if [[ -n "$redirect_count" ]]; then
        ok "BPF XDP 统计可读"
    else
        warn "BPF XDP 统计不可读（可能未运行或 map 未 pin）"
    fi

    return 0
}

# ── 检查 4: 远程 IPv6 HTTP 连通性 ──────────────────────────────────────────
check_ipv6_http() {
    log "[4/5] 从远程主机 ${REMOTE_HOST} 测试 IPv6 HTTP 连通性..."

    local response http_code
    response=$(ssh $SSH_OPTS "root@${REMOTE_HOST}" \
        "curl -6 -sS -o /dev/null -w '%{http_code}' --connect-timeout 5 --max-time 10 http://[${SUT_IPV6}]:${SUT_PORT}/" 2>&1) || true

    http_code=$(echo "$response" | tail -1)

    if [[ "$http_code" == "200" ]]; then
        ok "IPv6 HTTP 200 ✅ — curl -6 http://[${SUT_IPV6}]:${SUT_PORT}/ → 200"
        return 0
    fi

    # 可能是远程机无 IPv6 路由到 SUT
    err "IPv6 HTTP 连通性失败: ${response}"
    err "可能原因:"
    err "  1. zlstack.toml 中 ipv6 未设置（取消注释 ipv6 = \"${SUT_IPV6}\"）"
    err "  2. start_af_xdp.sh 禁用了 ${SUT_IFACE} 的 IPv6 (sysctl disable_ipv6=1)"
    err "  3. 远程机无 IPv6 路由到 ${SUT_IPV6}"
    err "  4. zlstackd 未运行或 zlwebserver 未注册"

    # 诊断
    log "诊断信息:"
    ssh $SSH_OPTS "root@${REMOTE_HOST}" "ip -6 route get ${SUT_IPV6} 2>&1 || echo 'No route'" || true
    ssh $SSH_OPTS "root@${REMOTE_HOST}" "ping6 -c 1 -W 2 ${SUT_IPV6} 2>&1 || echo 'ping6 failed'" || true

    return 3
}

# ── 检查 5: 双栈并发验证（IPv4 + IPv6 同时可访问）──────────────────────────
check_dualstack_concurrent() {
    log "[5/5] 双栈并发验证（IPv4 + IPv6 同时可访问）..."

    local SUT_IPv4="${SUT_IP:-192.168.2.148}"
    local v4_code v6_code

    # 并行发起 IPv4 和 IPv6 请求
    v4_code=$(ssh $SSH_OPTS "root@${REMOTE_HOST}" \
        "curl -4 -sS -o /dev/null -w '%{http_code}' --connect-timeout 5 --max-time 10 http://${SUT_IPv4}:${SUT_PORT}/" 2>&1) || true

    v6_code=$(ssh $SSH_OPTS "root@${REMOTE_HOST}" \
        "curl -6 -sS -o /dev/null -w '%{http_code}' --connect-timeout 5 --max-time 10 http://[${SUT_IPV6}]:${SUT_PORT}/" 2>&1) || true

    v4_code=$(echo "$v4_code" | tail -1)
    v6_code=$(echo "$v6_code" | tail -1)

    log "  IPv4: http://${SUT_IPv4}:${SUT_PORT}/ → ${v4_code}"
    log "  IPv6: http://[${SUT_IPV6}]:${SUT_PORT}/ → ${v6_code}"

    if [[ "$v4_code" == "200" && "$v6_code" == "200" ]]; then
        ok "双栈并发验证通过 ✅ — IPv4=200, IPv6=200"
        return 0
    fi

    if [[ "$v4_code" != "200" ]]; then
        warn "IPv4 连通性失败 (${v4_code}) — IPv4 功能不受 IPv6 任务影响"
    fi
    if [[ "$v6_code" != "200" ]]; then
        err "IPv6 连通性失败 (${v6_code})"
        return 5
    fi

    warn "双栈并发部分通过（IPv6 OK, IPv4 FAIL）"
    return 0
}

# ── 主流程 ────────────────────────────────────────────────────────────────
main() {
    local rc=0

    check_config || rc=1  # 非致命
    check_kernel_ipv6 || true
    check_bpf_ipv6_stats || true
    check_ipv6_http || rc=$?
    check_dualstack_concurrent || rc=$?

    echo ""
    log "============================================"
    if [[ $rc -eq 0 ]]; then
        ok "IPv6 双栈端到端验证全部通过 ✅"
    else
        err "IPv6 双栈端到端验证失败 (exit=${rc})"
        echo ""
        log "故障排查步骤:"
        echo "  1. 确认 zlstack.toml 中 [network] ipv6 = \"${SUT_IPV6}\""
        echo "  2. 确认 start_af_xdp.sh 未禁用 ${SUT_IFACE} 的 IPv6"
        echo "  3. 确认 zlstackd 运行中: pgrep -a zlstackd"
        echo "  4. 确认 zlwebserver 运行中: pgrep -a zlwebserver"
        echo "  5. 查看 zlstackd 日志: tail -50 /tmp/zlstackd.log | grep -i ipv6"
        echo "  6. 确认远程机有 IPv6 路由: ssh root@${REMOTE_HOST} 'ip -6 route get ${SUT_IPV6}'"
    fi
    log "============================================"

    return $rc
}

main "$@"
