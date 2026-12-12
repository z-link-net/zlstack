#!/usr/bin/env bash
# =============================================================================
# zlstack_doctor.sh — ZLStack 环境与硬件诊断医生 (Health & Compatibility Doctor)
#
# 自动检测：
#   1. CPU 拓扑与 NUMA 亲和性对齐
#   2. Linux 内核版本、BPF 选项与 memlock 资源上限
#   3. HugePages 大页内存预留与 hugetlbfs 挂载状态
#   4. 网卡驱动兼容性、AF_XDP 零拷贝（Zero-Copy）支持分级与 RSS 队列
#   5. 网卡环形缓冲区 (Ring Buffer)、MTU 与硬件卸载 (Offload) 特性
#   6. 运行时目录权限与必备工具链
#
# 提供一键诊断汇总与针对性的修复建议脚本，杜绝 90% 的初始部署与配置错误。
#
# 用法：
#   ./scripts/diag/zlstack_doctor.sh                  # 自动探测活跃物理网卡并诊断
#   ./scripts/diag/zlstack_doctor.sh -i ens16f0       # 指定网卡接口进行诊断
#   ./scripts/diag/zlstack_doctor.sh --json           # 输出 JSON 格式诊断结果
#   ./scripts/diag/zlstack_doctor.sh --help           # 查看帮助
# =============================================================================

set -uo pipefail

# 终端颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

TARGET_IFACE=""
OUTPUT_JSON=false
VERBOSE=false
DO_SNAPSHOT=false
SNAPSHOT_DIR=""

TOTAL_CHECKS=0
PASSED_CHECKS=0
WARN_CHECKS=0
FAIL_CHECKS=0

declare -a REMEDIATIONS=()
declare -a JSON_ITEMS=()

usage() {
    cat <<EOF
ZLStack 环境诊断医生 (zlstack_doctor.sh)

用法:
  $0 [选项]

选项:
  -i, --interface <iface>   指定待检测的物理网卡接口（默认自动检测活动接口）
  --json                    以 JSON 格式输出诊断结果（适用于 CI/CD 与自动化脚本）
  --snapshot [dir]          一键捕获全景现场快照打包归档（调用 collect_diagnostic.sh）
  -v, --verbose             显示更多环境细节信息
  -h, --help                显示帮助信息并退出

示例:
  $0
  $0 -i ens16f0
  $0 -i eth0 --json
  $0 --snapshot /tmp
EOF
    exit 0
}

# 解析命令行参数
while [[ $# -gt 0 ]]; do
    case "$1" in
        -i|--interface)
            TARGET_IFACE="$2"
            shift 2
            ;;
        --json)
            OUTPUT_JSON=true
            shift
            ;;
        --snapshot)
            DO_SNAPSHOT=true
            if [[ $# -gt 1 ]] && [[ "$2" != -* ]]; then
                SNAPSHOT_DIR="$2"
                shift
            fi
            shift
            ;;
        -v|--verbose)
            VERBOSE=true
            shift
            ;;
        -h|--help)
            usage
            ;;
        *)
            echo "未知参数: $1" >&2
            usage
            ;;
    esac
done

log_pass() {
    local title="$1"
    local desc="${2:-}"
    TOTAL_CHECKS=$((TOTAL_CHECKS + 1))
    PASSED_CHECKS=$((PASSED_CHECKS + 1))
    if [ "$OUTPUT_JSON" = false ]; then
        echo -e "  ${GREEN}[✓ PASS]${NC} ${BOLD}${title}${NC}${desc:+: $desc}"
    fi
    JSON_ITEMS+=("{\"level\":\"PASS\",\"title\":\"$title\",\"desc\":\"$desc\"}")
}

log_warn() {
    local title="$1"
    local desc="$2"
    local fix="${3:-}"
    TOTAL_CHECKS=$((TOTAL_CHECKS + 1))
    WARN_CHECKS=$((WARN_CHECKS + 1))
    if [ "$OUTPUT_JSON" = false ]; then
        echo -e "  ${YELLOW}[⚠ WARN]${NC} ${BOLD}${title}${NC}: $desc"
        if [ -n "$fix" ]; then
            echo -e "           ${CYAN}建议修复:${NC} $fix"
        fi
    fi
    if [ -n "$fix" ]; then
        REMEDIATIONS+=("# [WARN] $title\n$fix")
    fi
    JSON_ITEMS+=("{\"level\":\"WARN\",\"title\":\"$title\",\"desc\":\"$desc\",\"fix\":\"$fix\"}")
}

log_fail() {
    local title="$1"
    local desc="$2"
    local fix="${3:-}"
    TOTAL_CHECKS=$((TOTAL_CHECKS + 1))
    FAIL_CHECKS=$((FAIL_CHECKS + 1))
    if [ "$OUTPUT_JSON" = false ]; then
        echo -e "  ${RED}[✗ FAIL]${NC} ${BOLD}${title}${NC}: $desc"
        if [ -n "$fix" ]; then
            echo -e "           ${CYAN}必须修复:${NC} $fix"
        fi
    fi
    if [ -n "$fix" ]; then
        REMEDIATIONS+=("# [FAIL] $title\n$fix")
    fi
    JSON_ITEMS+=("{\"level\":\"FAIL\",\"title\":\"$title\",\"desc\":\"$desc\",\"fix\":\"$fix\"}")
}

section() {
    if [ "$OUTPUT_JSON" = false ]; then
        echo ""
        echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
        echo -e "${BOLD}${CYAN}▶ $1${NC}"
        echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    fi
}

# -----------------------------------------------------------------------------
# 1. 自动探测目标网卡
# -----------------------------------------------------------------------------
detect_interface() {
    if [ -n "$TARGET_IFACE" ]; then
        if [ ! -d "/sys/class/net/$TARGET_IFACE" ]; then
            log_fail "网卡接口探测" "指定的网卡接口 '$TARGET_IFACE' 不存在" "请使用 'ip link' 确认接口名称"
            return 1
        fi
        return 0
    fi

    # 优先检测典型的高性能网卡 (ens*, enp*, eth*) 且处于 UP 状态的非回环接口
    local candidate=""
    for iface in $(ip -o link show up 2>/dev/null | awk -F': ' '{print $2}' | grep -vE "^lo$|^docker|^veth|^virbr|^br-"); do
        # 排除无线与虚拟接口
        if [ -d "/sys/class/net/$iface/device" ]; then
            candidate="$iface"
            break
        fi
    done

    # 若未找到活跃硬件接口，使用默认路由所在接口
    if [ -z "$candidate" ]; then
        candidate=$(ip route show default 2>/dev/null | awk '/default/ {print $5}' | head -n1)
    fi

    if [ -n "$candidate" ]; then
        TARGET_IFACE="$candidate"
    else
        # 兜底：列出第一个非 lo 接口
        TARGET_IFACE=$(ip -o link show 2>/dev/null | awk -F': ' '{print $2}' | grep -v "^lo$" | head -n1)
    fi

    if [ -z "$TARGET_IFACE" ]; then
        log_fail "网卡接口探测" "未能在当前系统中探测到可用的物理网络接口" "请手动指定 -i <iface>"
        return 1
    fi
    return 0
}

# -----------------------------------------------------------------------------
# 2. Linux 内核与操作系统特性检测
# -----------------------------------------------------------------------------
check_kernel_and_os() {
    section "1. 操作系统与 Linux 内核特性"

    local arch
    arch=$(uname -m)
    if [[ "$arch" == "x86_64" || "$arch" == "aarch64" ]]; then
        log_pass "CPU 体系架构" "$arch (受支持)"
    else
        log_fail "CPU 体系架构" "$arch (非官方测试架构，建议 x86_64 或 aarch64)" ""
    fi

    local kver
    kver=$(uname -r)
    local kmajor kminor
    kmajor=$(echo "$kver" | cut -d. -f1)
    kminor=$(echo "$kver" | cut -d. -f2)

    # AF_XDP 最低需要 5.4，推荐 5.10+，最优 5.15/6.x
    if [ "$kmajor" -gt 5 ] || { [ "$kmajor" -eq 5 ] && [ "$kminor" -ge 15 ]; }; then
        log_pass "Linux 内核版本" "$kver (达到最优等级 >= 5.15，支持完整 XSK 原生零拷贝与 busy-poll)"
    elif [ "$kmajor" -eq 5 ] && [ "$kminor" -ge 10 ]; then
        log_pass "Linux 内核版本" "$kver (达到推荐等级 >= 5.10)"
    elif [ "$kmajor" -eq 5 ] && [ "$kminor" -ge 4 ]; then
        log_warn "Linux 内核版本" "$kver (高于最低要求 5.4，但建议升级至 5.15+ 以获得最佳 AF_XDP 性能与硬件卸载支持)" "建议升级至 LTS 5.15 或 6.x 内核"
    else
        log_fail "Linux 内核版本" "$kver (过低，AF_XDP 最低需要 Linux 5.4)" "请升级 Linux 内核至 5.15 或以上"
    fi

    # 检查内核配置 CONFIG_XDP_SOCKETS 与 CONFIG_BPF_SYSCALL
    local kconfig=""
    if [ -f "/boot/config-$kver" ]; then
        kconfig="/boot/config-$kver"
    elif [ -f "/proc/config.gz" ]; then
        kconfig="/tmp/doctor_kconfig"
        zcat /proc/config.gz > "$kconfig" 2>/dev/null || true
    fi

    if [ -n "$kconfig" ] && [ -f "$kconfig" ]; then
        if grep -q "CONFIG_XDP_SOCKETS=y" "$kconfig"; then
            log_pass "内核 XDP_SOCKETS 支持" "CONFIG_XDP_SOCKETS=y (已编译进内核)"
        elif grep -q "CONFIG_XDP_SOCKETS=m" "$kconfig"; then
            log_pass "内核 XDP_SOCKETS 支持" "CONFIG_XDP_SOCKETS=m (作为模块加载)"
        else
            log_fail "内核 XDP_SOCKETS 支持" "未启用 CONFIG_XDP_SOCKETS" "内核需启用 CONFIG_XDP_SOCKETS=y"
        fi

        if grep -q "CONFIG_BPF_SYSCALL=y" "$kconfig"; then
            log_pass "内核 BPF 系统调用支持" "CONFIG_BPF_SYSCALL=y"
        else
            log_fail "内核 BPF 系统调用支持" "未启用 CONFIG_BPF_SYSCALL" "内核需开启 CONFIG_BPF_SYSCALL=y"
        fi
        [ "$kconfig" = "/tmp/doctor_kconfig" ] && rm -f "$kconfig"
    else
        log_warn "内核配置检查" "未找到 /boot/config-$kver 或 /proc/config.gz，跳过编译选项细查" ""
    fi

    # 检查 BPF 文件系统挂载
    if mount | grep -q "type bpf"; then
        log_pass "BPF 文件系统挂载" "已挂载至 $(mount | grep 'type bpf' | awk '{print $3}' | head -n1)"
    else
        log_warn "BPF 文件系统挂载" "/sys/fs/bpf 尚未挂载，可能影响 XSKMAP 与端口重定向 Map 固定" "sudo mount -t bpf bpf /sys/fs/bpf"
    fi

    # 检查锁定内存限制 memlock (AF_XDP UMEM 注册需要足够的 memlock 空间)
    local memlock_kb
    memlock_kb=$(ulimit -l 2>/dev/null || echo "0")
    if [ "$memlock_kb" = "unlimited" ]; then
        log_pass "内存锁定上限 (memlock)" "unlimited (无限制，完全满足 UMEM 大页要求)"
    elif [ "$memlock_kb" -ge 2097152 ]; then # >= 2GB
        log_pass "内存锁定上限 (memlock)" "${memlock_kb} KB (>= 2GB，满足当前 UMEM 大小)"
    else
        log_fail "内存锁定上限 (memlock)" "${memlock_kb} KB (过小，可能导致 setsockopt(XDP_UMEM_REG) 报 ENOMEM/EPERM)" "执行 'ulimit -l unlimited' 或在 /etc/security/limits.conf 设置 '* soft memlock unlimited'"
    fi
}

# -----------------------------------------------------------------------------
# 3. CPU 拓扑与 NUMA 对齐检测
# -----------------------------------------------------------------------------
check_cpu_and_numa() {
    section "2. CPU 拓扑与 NUMA 亲和性"

    local cpus sockets numas
    cpus=$(nproc 2>/dev/null || grep -c ^processor /proc/cpuinfo)
    sockets=$(lscpu 2>/dev/null | awk -F': +' '/Socket\(s\):/ {print $2}' || echo "1")
    numas=$(lscpu 2>/dev/null | awk -F': +' '/NUMA node\(s\):/ {print $2}' || echo "1")

    log_pass "CPU 核心规模" "总核心数: ${cpus}，物理 Socket: ${sockets}，NUMA 节点: ${numas}"

    # 检测 CPU 调频策略 (governor)
    if [ -f "/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor" ]; then
        local gov
        gov=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo "unknown")
        if [ "$gov" = "performance" ]; then
            log_pass "CPU 调频策略 (Governor)" "performance (高性能模式，微秒级低抖动)"
        else
            log_warn "CPU 调频策略 (Governor)" "$gov (非 performance 模式，可能引起突发延迟与抖动)" "sudo cpupower frequency-set -g performance 或 echo performance | sudo tee /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor"
        fi
    else
        log_warn "CPU 调频状态" "未检测到 cpufreq scaling_governor (虚拟机环境或驱动未暴露)" ""
    fi

    # 检测目标网卡 PCI NUMA 节点与 CPU NUMA 对齐
    if [ -d "/sys/class/net/$TARGET_IFACE/device" ]; then
        local nic_numa
        nic_numa=$(cat "/sys/class/net/$TARGET_IFACE/device/numa_node" 2>/dev/null || echo "-1")
        if [ "$nic_numa" -ge 0 ]; then
            log_pass "网卡 NUMA 节点绑定" "网卡 $TARGET_IFACE 归属 NUMA 节点 $nic_numa"
            if [ "$OUTPUT_JSON" = false ]; then
                echo -e "           ${CYAN}建议优化:${NC} 启动 zlstackd 时建议绑定到 NUMA node $nic_numa 的 CPU 核心 (numactl -N $nic_numa -m $nic_numa)"
            fi
        elif [ "$nic_numa" -eq -1 ]; then
            log_warn "网卡 NUMA 节点探测" "网卡 $TARGET_IFACE numa_node 为 -1 (KVM/虚拟化或未分配 NUMA 亲和)" "若在宿主机，请检查 virsh vcpu/numatune 配置"
        fi
    fi
}

# -----------------------------------------------------------------------------
# 4. HugePages 大页内存检测
# -----------------------------------------------------------------------------
check_hugepages() {
    section "3. HugePages 大页内存状态"

    local nr_hp free_hp hp_size_kb
    nr_hp=$(cat /proc/sys/vm/nr_hugepages 2>/dev/null || echo "0")
    free_hp=$(grep -i "HugePages_Free" /proc/meminfo 2>/dev/null | awk '{print $2}' || echo "0")
    hp_size_kb=$(grep -i "Hugepagesize" /proc/meminfo 2>/dev/null | awk '{print $2}' || echo "2048")

    local hp_size_mb=$(( hp_size_kb / 1024 ))
    local total_mb=$(( nr_hp * hp_size_mb ))
    local free_mb=$(( free_hp * hp_size_mb ))

    if [ "$nr_hp" -ge 1024 ]; then
        log_pass "大页预留数量" "总计 ${nr_hp} 个 (${total_mb} MB, 剩余 ${free_hp} 个 / ${free_mb} MB)，完全满足高并发零拷贝 UMEM 要求"
    elif [ "$nr_hp" -ge 512 ]; then
        log_pass "大页预留数量" "总计 ${nr_hp} 个 (${total_mb} MB，满足基础运行需求)"
    elif [ "$nr_hp" -gt 0 ]; then
        log_warn "大页预留数量" "仅预留 ${nr_hp} 个 (${total_mb} MB)，50k 极端并发下可能耗尽 UMEM 槽位" "sudo sysctl -w vm.nr_hugepages=1024"
    else
        log_fail "大页预留数量" "未预留任何大页 (nr_hugepages = 0)" "sudo sysctl -w vm.nr_hugepages=1024 并持久化至 /etc/sysctl.d/99-hugepages.conf"
    fi

    # 检查 hugetlbfs 挂载点
    if mount | grep -q "type hugetlbfs"; then
        local hp_mount
        hp_mount=$(mount | grep "type hugetlbfs" | awk '{print $3}' | head -n1)
        log_pass "HugePages 挂载点" "已挂载至 $hp_mount"

        # 检查读写权限
        if [ -w "$hp_mount" ]; then
            log_pass "HugePages 挂载目录权限" "$hp_mount 具备写权限"
        else
            log_fail "HugePages 挂载目录权限" "$hp_mount 当前用户无写入权限" "sudo chmod 777 $hp_mount"
        fi
    else
        log_fail "HugePages 挂载点" "未检测到 hugetlbfs 挂载" "sudo mkdir -p /dev/hugepages && sudo mount -t hugetlbfs hugetlbfs /dev/hugepages"
    fi
}

# -----------------------------------------------------------------------------
# 5. 网卡驱动与 AF_XDP 零拷贝能力评级
# -----------------------------------------------------------------------------
check_nic_and_driver() {
    section "4. 物理网卡与 AF_XDP 零拷贝能力分级 (接口: $TARGET_IFACE)"

    # 检查接口运行状态
    local operstate
    operstate=$(cat "/sys/class/net/$TARGET_IFACE/operstate" 2>/dev/null || echo "unknown")
    if [ "$operstate" = "up" ]; then
        log_pass "网卡链路状态" "$TARGET_IFACE 处于 UP 状态"
    else
        log_warn "网卡链路状态" "$TARGET_IFACE 当前为 $operstate 状态" "sudo ip link set dev $TARGET_IFACE up"
    fi

    # 探测驱动名称
    local driver="unknown"
    if command -v ethtool >/dev/null 2>&1; then
        driver=$(ethtool -i "$TARGET_IFACE" 2>/dev/null | awk -F': +' '/driver:/ {print $2}')
    fi
    if [ -z "$driver" ] || [ "$driver" = "unknown" ]; then
        if [ -d "/sys/class/net/$TARGET_IFACE/device/driver" ]; then
            driver=$(basename "$(readlink "/sys/class/net/$TARGET_IFACE/device/driver")")
        fi
    fi

    # 驱动分级标准：
    # 驱动分级与硬件适配矩阵标准：
    # Tier 1 (Native AF_XDP Zero-Copy & DPDK): i40e, ice, ixgbe, mlx5_core, igb, nfp
    # DPDK Bypass: vfio-pci, uio_pci_generic, igb_uio
    # Tier 2 (Driver Native XDP, Copy Mode): virtio_net, tun/tap, veth, bnxt_en, r8169
    # Tier 3 (Generic XDP only)
    case "$driver" in
        ixgbe|i40e|ice|mlx5_core|igb|nfp)
            log_pass "网卡驱动等级" "驱动 '$driver' (Tier 1: 完美支持 AF_XDP 原生零拷贝 XDP_ZEROCOPY 硬件 DMA，同时支持 DPDK 模式)"
            ;;
        vfio-pci|uio_pci_generic|igb_uio)
            log_pass "网卡驱动等级" "驱动 '$driver' (DPDK 专用旁路: 完美支持 DPDK VFIO/UIO 硬件直通极速数据面，推荐 backend = \"dpdk\")"
            ;;
        virtio_net|veth|tun|bnxt_en|r8169)
            log_warn "网卡驱动等级" "驱动 '$driver' (Tier 2: 支持原生 XDP，但通常仅支持 XDP_COPY 拷贝模式，吞吐约为零拷贝 40%~60%)" "裸金属生产推荐使用 Intel (ixgbe/i40e/ice) 或 Mellanox 网卡；若需在虚拟化环境下追求极限线速吞吐，推荐切换为 DPDK 模式 (配置 backend = \"dpdk\" 并绑定 vfio-pci)"
            ;;
        *)
            log_warn "网卡驱动等级" "驱动 '$driver' (未在已知零拷贝硬件白名单中，可能仅支持 Generic XDP)" "使用 'ethtool -i $TARGET_IFACE' 进一步查证；若硬件支持 DPDK，推荐评估 DPDK 模式"
            ;;
    esac

    # 检查 DPDK 驱动内核模块可用性
    if lsmod | grep -qE "vfio_pci|uio_pci_generic|igb_uio"; then
        log_pass "DPDK 内核模块" "已加载 DPDK 驱动模块 ($(lsmod | grep -oE "vfio_pci|uio_pci_generic|igb_uio" | sort -u | tr '\n' ' '))"
    elif modinfo vfio-pci >/dev/null 2>&1 || modinfo uio_pci_generic >/dev/null 2>&1; then
        log_pass "DPDK 内核模块" "系统内核包含 VFIO/UIO 驱动支持 (按需加载: sudo modprobe vfio-pci)"
    else
        log_warn "DPDK 内核模块" "未检测到 VFIO/UIO 内核模块，DPDK 旁路模式可能不可用" "sudo modprobe vfio-pci"
    fi

    # 检查网卡速度
    if [ -f "/sys/class/net/$TARGET_IFACE/speed" ]; then
        local speed
        speed=$(cat "/sys/class/net/$TARGET_IFACE/speed" 2>/dev/null || echo "-1")
        if [ "$speed" -ge 10000 ]; then
            log_pass "网卡协商速率" "${speed} Mbps (>= 10Gbps 高速网卡)"
        elif [ "$speed" -gt 0 ]; then
            log_pass "网卡协商速率" "${speed} Mbps"
        else
            log_warn "网卡协商速率" "无法读取速率 (虚拟网卡或未连接网线)" ""
        fi
    fi

    # 检查 MTU 设置
    local mtu
    mtu=$(cat "/sys/class/net/$TARGET_IFACE/mtu" 2>/dev/null || echo "1500")
    if [ "$mtu" -le 1500 ]; then
        log_pass "网卡 MTU 设置" "MTU = $mtu (与标准 2048/4096 UMEM Chunk 兼容)"
    else
        log_warn "网卡 MTU 设置" "MTU = $mtu (> 1500 Jumbo 帧，需确保 zlstack.toml 中 umem chunk 设置为 4096 字节)" "sudo ip link set dev $TARGET_IFACE mtu 1500"
    fi

    # 检查 Combined 队列通道数
    if command -v ethtool >/dev/null 2>&1; then
        local ch_combined max_combined
        ch_combined=$(ethtool -l "$TARGET_IFACE" 2>/dev/null | awk '/Combined:/ {print $2}' | tail -n1)
        max_combined=$(ethtool -l "$TARGET_IFACE" 2>/dev/null | awk '/Combined:/ {print $2}' | head -n1)

        if [ -n "$ch_combined" ] && [ "$ch_combined" != "n/a" ]; then
            if [ "$ch_combined" -ge 4 ]; then
                log_pass "网卡队列数 (Combined)" "当前设置 $ch_combined 队列 (最大支持 $max_combined 队列，满足多核并行)"
            else
                log_warn "网卡队列数 (Combined)" "当前设置 $ch_combined 队列 (最大支持 $max_combined 队列，未充分发挥多核能力)" "sudo ethtool -L $TARGET_IFACE combined 4"
            fi
        fi

        # 检查 Ring Buffer 大小
        local rx_ring tx_ring max_rx max_tx
        max_rx=$(ethtool -g "$TARGET_IFACE" 2>/dev/null | awk '/RX:/ {print $2}' | head -n1)
        rx_ring=$(ethtool -g "$TARGET_IFACE" 2>/dev/null | awk '/RX:/ {print $2}' | tail -n1)
        max_tx=$(ethtool -g "$TARGET_IFACE" 2>/dev/null | awk '/TX:/ {print $2}' | head -n1)
        tx_ring=$(ethtool -g "$TARGET_IFACE" 2>/dev/null | awk '/TX:/ {print $2}' | tail -n1)

        if [ -n "$rx_ring" ] && [ "$rx_ring" != "n/a" ]; then
            if [ "$rx_ring" -ge 2048 ]; then
                log_pass "网卡环形缓冲区 (Ring Buffer)" "RX: $rx_ring / TX: $tx_ring (容量充足，可有效吸收高并发突发)"
            else
                log_warn "网卡环形缓冲区 (Ring Buffer)" "RX: $rx_ring / TX: $tx_ring (偏小，高压下容易造成丢包)" "sudo ethtool -G $TARGET_IFACE rx 2048 tx 2048 (最大可设 $max_rx)"
            fi
        fi

        # 检查硬件校验和与分片卸载 (Offload)
        local rx_csum tx_csum tso gro rx_gro_hw lro
        rx_csum=$(ethtool -k "$TARGET_IFACE" 2>/dev/null | awk '/rx-checksumming:/ {print $2}')
        tx_csum=$(ethtool -k "$TARGET_IFACE" 2>/dev/null | awk '/tx-checksum-ip-generic:|tx-checksum-ipv4:/ {print $2}' | head -n1)
        tso=$(ethtool -k "$TARGET_IFACE" 2>/dev/null | awk '/tcp-segmentation-offload:/ {print $2}')

        log_pass "硬件卸载特性" "RX-CSUM: ${rx_csum:-unknown} | TX-CSUM: ${tx_csum:-unknown} | TSO: ${tso:-unknown}"

        # P2 阶段 A：网卡 RSC/GRO 接收聚合卸载能力探测（仅 mlx5/ice 等支持驱动可产出聚合大段）
        # rx-gro-hw = NIC 硬件 GRO；off 且可切换 (on/off 而非 fixed) 表示硬件具备 RSC/GRO 能力
        rx_gro_hw=$(ethtool -k "$TARGET_IFACE" 2>/dev/null | awk '/^rx-gro-hw:/ {print $2}')
        gro=$(ethtool -k "$TARGET_IFACE" 2>/dev/null | awk '/^generic-receive-offload:/ {print $2}')
        lro=$(ethtool -k "$TARGET_IFACE" 2>/dev/null | awk '/^large-receive-offload:/ {print $2}')
        if [ -n "$rx_gro_hw" ] && [ "$rx_gro_hw" != "n/a" ] && [ "$rx_gro_hw" != "off-fixed" ] && [ "$rx_gro_hw" != "on-fixed" ]; then
            if [ "$rx_gro_hw" = "on" ]; then
                log_pass "网卡 RSC/GRO 卸载 (阶段 A)" "rx-gro-hw=on，NIC 硬件聚合就绪 (可置 offload_rx_gro=true 启用大段单段交付快路径)"
            else
                log_warn "网卡 RSC/GRO 卸载 (阶段 A)" "驱动支持 rx-gro-hw (当前 $rx_gro_hw)，需显式开启并经 A/B 取证" "sudo ethtool -K $TARGET_IFACE rx-gro-hw on rx-checksum on"
            fi
        elif [ -n "$lro" ] && { [ "$lro" = "on" ] || [ "$lro" = "off" ]; }; then
            log_warn "网卡 RSC/GRO 卸载 (阶段 A)" "仅检测到 LRO ($lro)，无 rx-gro-hw；建议回退栈内软聚合 (阶段 B: offload_rx_gro 经 zlstack 映射到 zlink offload.rx_gro)" "sudo ethtool -K $TARGET_IFACE lro off 并启用 zlstack 阶段 B 软聚合"
        else
            log_warn "网卡 RSC/GRO 卸载 (阶段 A)" "驱动/网卡不支持硬件 RSC/GRO (rx-gro-hw=${rx_gro_hw:-n/a})，须回退阶段 B 栈内软聚合" "配置 offload_rx_gro=true 走 zlink ingestBatch 软聚合 (A/B 达标后保留)"
        fi
    fi
}

# -----------------------------------------------------------------------------
# 6. 运行环境与依赖工具链检测
# -----------------------------------------------------------------------------
check_tools_and_ipc() {
    section "5. 运行环境与依赖工具链"

    # 工具链存在性
    local tools=("ethtool" "ip" "bpftool" "numactl" "zig")
    local missing_tools=()
    for tool in "${tools[@]}"; do
        if command -v "$tool" >/dev/null 2>&1; then
            local ver=""
            [ "$tool" = "zig" ] && ver=" ($(zig version))"
            log_pass "依赖工具: $tool" "已安装$ver"
        else
            missing_tools+=("$tool")
            log_warn "依赖工具: $tool" "未找到命令 $tool" "建议安装: apt-get install -y $tool / yum install -y $tool"
        fi
    done

    # IPC 共享目录检测
    local ipc_dir="/tmp/zlstack"
    if [ ! -d "$ipc_dir" ]; then
        mkdir -p "$ipc_dir" 2>/dev/null || true
    fi
    if [ -w "$ipc_dir" ]; then
        log_pass "IPC UDS 通信目录" "$ipc_dir (可读写)"
    else
        log_fail "IPC UDS 通信目录" "$ipc_dir (无法创建或不可写)" "sudo mkdir -p $ipc_dir && sudo chmod 777 $ipc_dir"
    fi
}

# -----------------------------------------------------------------------------
# 7. 诊断总结与一键修复脚本生成
# -----------------------------------------------------------------------------
print_summary() {
    section "6. 诊断结论与建议汇总"

    if [ "$OUTPUT_JSON" = true ]; then
        local json_items_str
        json_items_str=$(IFS=,; echo "${JSON_ITEMS[*]}")
        cat <<EOF
{
  "total": $TOTAL_CHECKS,
  "passed": $PASSED_CHECKS,
  "warn": $WARN_CHECKS,
  "fail": $FAIL_CHECKS,
  "interface": "$TARGET_IFACE",
  "checks": [
    $json_items_str
  ]
}
EOF
        return
    fi

    echo ""
    echo -e "${BOLD}诊断检查统计:${NC}"
    echo -e "  - 总检查项:  ${BOLD}${TOTAL_CHECKS}${NC}"
    echo -e "  - 通过项:    ${GREEN}${BOLD}${PASSED_CHECKS}${NC}"
    echo -e "  - 警告项:    ${YELLOW}${BOLD}${WARN_CHECKS}${NC}"
    echo -e "  - 阻断项:    ${RED}${BOLD}${FAIL_CHECKS}${NC}"
    echo ""

    if [ "$FAIL_CHECKS" -eq 0 ] && [ "$WARN_CHECKS" -eq 0 ]; then
        echo -e "${GREEN}${BOLD}🎉 系统环境完全就绪！满足 AF_XDP 原生零拷贝与超高并发极速运行标准。${NC}"
    elif [ "$FAIL_CHECKS" -eq 0 ]; then
        echo -e "${YELLOW}${BOLD}✓ 系统可以正常运行 ZLStack，但存在可优化的环境配置项（见上方建议）。${NC}"
    else
        echo -e "${RED}${BOLD}✗ 存在阻断级配置错误，必须修复后方可启动 ZLStack 旁路协议栈。${NC}"
    fi

    if [ ${#REMEDIATIONS[@]} -gt 0 ]; then
        echo ""
        echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
        echo -e "${BOLD}${CYAN}🛠  一键快速修复脚本 (可直接复制执行):${NC}"
        echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
        echo "#!/usr/bin/env bash"
        echo "set -e"
        for rem in "${REMEDIATIONS[@]}"; do
            echo -e "$rem"
        done
        echo ""
    fi
}

# 主执行流程
detect_interface || exit 1
check_kernel_and_os
check_cpu_and_numa
check_hugepages
check_nic_and_driver
check_tools_and_ipc
print_summary

if [ "$DO_SNAPSHOT" = true ]; then
    echo ""
    echo -e "${CYAN}${BOLD}===> 执行现场快照采集 (collect_diagnostic.sh)...${NC}"
    SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    cmd=("$SCRIPT_DIR/collect_diagnostic.sh")
    if [ -n "$TARGET_IFACE" ]; then
        cmd+=("-i" "$TARGET_IFACE")
    fi
    if [ -n "$SNAPSHOT_DIR" ]; then
        cmd+=("-o" "$SNAPSHOT_DIR")
    fi
    "${cmd[@]}"
fi

if [ "$FAIL_CHECKS" -gt 0 ]; then
    exit 1
fi
exit 0
