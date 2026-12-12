#!/usr/bin/env bash
# =============================================================================
# host_numa_diagnose.sh
# 宿主机 NUMA 拓扑诊断脚本（在 KVM 宿主机上运行）
#
# 目的：确认物理 NIC (Intel X540-AT2) 真实 NUMA 节点，
#       检查客户机 vCPU pinning 是否与物理 NIC NUMA 对齐。
#
# 用法：bash host_numa_diagnose.sh [客户机名称]
#   默认客户机名称会从 virsh list 自动检测包含 zlstack 的客户机
# =============================================================================

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -uo pipefail

# 颜色输出
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

section() {
    echo ""
    echo -e "${BLUE}================================================================${NC}"
    echo -e "${BLUE} $1${NC}"
    echo -e "${BLUE}================================================================${NC}"
}

info()    { echo -e "${GREEN}[INFO]${NC} $1"; }
warn()    { echo -e "${YELLOW}[WARN]${NC} $1"; }
error()   { echo -e "${RED}[ERROR]${NC} $1"; }

# -----------------------------------------------------------------------------
# 0. 检测运行环境
# -----------------------------------------------------------------------------
section "0. 宿主机环境确认"
if ! systemd-detect-virt 2>/dev/null | grep -qE "none|baremetal"; then
    if [ "$(systemd-detect-virt 2>/dev/null)" != "none" ] && [ -n "$(systemd-detect-virt 2>/dev/null)" ]; then
        warn "当前似乎不是 bare-metal 宿主机 (virt=$(systemd-detect-virt 2>/dev/null))"
        warn "此脚本应在 KVM 宿主机上运行，而非客户机内"
    fi
fi
info "主机名: $(hostname)"
info "内核: $(uname -r)"
info "当前时间: $(date)"

# -----------------------------------------------------------------------------
# 1. 物理 CPU 拓扑
# -----------------------------------------------------------------------------
section "1. 物理 CPU 拓扑"
echo "--- lscpu (NUMA 部分) ---"
lscpu | grep -E "Architecture|CPU\(s\)|Thread|Core|Socket|NUMA|Hypervisor|Virtualization|Model name" || true

echo ""
echo "--- NUMA 节点 CPU 分布 ---"
for n in /sys/devices/system/node/node[0-9]*; do
    [ -d "$n" ] || continue
    node_id=$(basename "$n" | sed 's/node//')
    echo "NUMA node $node_id: $(cat $n/cpulist 2>/dev/null)"
done

echo ""
echo "--- numactl --hardware ---"
numactl --hardware 2>/dev/null || warn "numactl 不可用，请安装 numactl 包"

# -----------------------------------------------------------------------------
# 2. 查找物理 NIC (Intel X540-AT2, PCI ID 8086:1528)
# -----------------------------------------------------------------------------
section "2. 物理 NIC (Intel X540-AT2) 定位"

echo "--- lspci 查找 X540 设备 ---"
X540_BDFS=$(lspci -nn -d 8086:1528 2>/dev/null | awk '{print $1}')
if [ -z "$X540_BDFS" ]; then
    warn "未找到 PCI ID 8086:1528 (X540-AT2) 设备"
    warn "尝试查找所有 Intel 网卡:"
    lspci -nn | grep -iE "ethernet" | grep -i "intel" || true
else
    info "找到 X540 设备: $X540_BDFS"
fi

echo ""
echo "--- 每个 X540 设备的 NUMA 节点 ---"
for bdf in $X540_BDFS; do
    numa_node=$(cat /sys/bus/pci/devices/0000:$bdf/numa_node 2>/dev/null)
    driver=$(lspci -k -s $bdf 2>/dev/null | grep "Kernel driver" | awk -F: '{print $2}' | tr -d ' ')
    iommu_group=$(readlink /sys/bus/pci/devices/0000:$bdf/iommu_group 2>/dev/null | xargs basename 2>/dev/null)
    echo "  $bdf: NUMA node=$numa_node  driver=$driver  iommu_group=$iommu_group"
done

echo ""
echo "--- 所有网络设备 NUMA 汇总 ---"
for dev in /sys/class/net/*/device; do
    [ -e "$dev" ] || continue
    netdev=$(echo "$dev" | sed 's|/sys/class/net/||;s|/device||')
    bdf=$(basename $(readlink -f $dev 2>/dev/null) 2>/dev/null)
    numa_node=$(cat $dev/numa_node 2>/dev/null)
    driver=$(lspci -k -s $bdf 2>/dev/null | grep "in use" | awk -F: '{print $2}' | tr -d ' ')
    echo "  $netdev ($bdf): NUMA=$numa_node driver=$driver"
done

# -----------------------------------------------------------------------------
# 3. VFIO / IOMMU 状态
# -----------------------------------------------------------------------------
section "3. VFIO / IOMMU 状态"

echo "--- 内核启动参数 (IOMMU) ---"
cat /proc/cmdline
echo ""
if grep -qE "intel_iommu=on|iommu=pt|amd_iommu=on" /proc/cmdline; then
    info "IOMMU 已在内核参数中启用"
else
    warn "未在内核参数中找到 intel_iommu=on / amd_iommu=on / iommu=pt"
    warn "VFIO passthrough 可能未正确配置 IOMMU"
fi

echo ""
echo "--- dmesg IOMMU/DMAR ---"
dmesg 2>/dev/null | grep -iE "iommu|dmar|vfio" | head -15 || warn "dmesg 不可读"

echo ""
echo "--- IOMMU groups ---"
ls /sys/kernel/iommu_groups/ 2>/dev/null | head -10 || warn "无 IOMMU groups"
echo "..."
echo "X540 所在 IOMMU groups:"
for bdf in $X540_BDFS; do
    g=$(readlink /sys/bus/pci/devices/0000:$bdf/iommu_group 2>/dev/null | xargs basename 2>/dev/null)
    echo "  $bdf → group $g"
done

echo ""
echo "--- VFIO 设备 ---"
ls -la /dev/vfio/ 2>/dev/null || warn "无 /dev/vfio 设备"
echo ""
echo "--- vfio-pci 模块状态 ---"
lsmod | grep -E "vfio|ixgbe" || true

# -----------------------------------------------------------------------------
# 4. 客户机配置 (virsh)
# -----------------------------------------------------------------------------
section "4. 客户机配置 (virsh)"

if ! command -v virsh &>/dev/null; then
    warn "virsh 不可用，跳过客户机配置检查"
    warn "如果是非 libvirt 管理（纯 QEMU），请手动检查 QEMU 启动命令"
else
    GUEST_NAME="${1:-}"
    if [ -z "$GUEST_NAME" ]; then
        echo "--- 运行中的客户机 ---"
        virsh list --name 2>/dev/null
        echo ""
        # 自动检测包含 zlstack 的客户机
        for g in $(virsh list --name 2>/dev/null); do
            xml=$(virsh dumpxml "$g" 2>/dev/null)
            if echo "$xml" | grep -q "8086:1528\|X540\|xlstack"; then
                GUEST_NAME="$g"
                info "自动检测到目标客户机: $GUEST_NAME"
                break
            fi
        done
    fi

    if [ -n "$GUEST_NAME" ]; then
        info "检查客户机: $GUEST_NAME"

        echo ""
        echo "--- 客户机 vCPU pinning ---"
        virsh vcpuinfo "$GUEST_NAME" 2>/dev/null

        echo ""
        echo "--- 客户机 NUMA topology (XML) ---"
        virsh dumpxml "$GUEST_NAME" 2>/dev/null | grep -A2 -E "<cpu|<numatune|<vcpu|cputune|<cell|<topology" | head -60

        echo ""
        echo "--- 客户机 PCI hostdev (passthrough 设备) ---"
        virsh dumpxml "$GUEST_NAME" 2>/dev/null | grep -A5 -E "hostdev|<address" | grep -A5 "pci" | head -40

        echo ""
        echo "--- 客户机内存绑定 (numatune) ---"
        virsh dumpxml "$GUEST_NAME" 2>/dev/null | sed -n '/<numatune>/,/<\/numatune>/p'
    else
        warn "未找到目标客户机，请手动指定: bash $0 <客户机名称>"
    fi
fi

# -----------------------------------------------------------------------------
# 5. 物理 NIC IRQ 亲和性 (宿主机侧)
# -----------------------------------------------------------------------------
section "5. 物理 NIC IRQ 亲和性 (宿主机侧)"

for bdf in $X540_BDFS; do
    netdev=$(ls /sys/bus/pci/devices/0000:$bdf/net/ 2>/dev/null | head -1)
    if [ -n "$netdev" ]; then
        echo "--- $netdev ($bdf) IRQ 分布 ---"
        grep "$netdev" /proc/interrupts 2>/dev/null | head -20
        echo ""
        echo "--- $netdev IRQ smp_affinity ---"
        for irq in $(grep "$netdev" /proc/interrupts 2>/dev/null | awk -F: '{print $1}' | tr -d ' '); do
            echo "  IRQ $irq → CPU(s): $(cat /proc/irq/$irq/smp_affinity_list 2>/dev/null)"
        done
    else
        warn "$bdf 在宿主机侧无 netdev（可能已被 VFIO 绑定，透传给客户机）"
        info "这是正常情况 — passthrough 后宿主机看不到该网卡接口"
    fi
done

# -----------------------------------------------------------------------------
# 6. 关键诊断结论
# -----------------------------------------------------------------------------
section "6. 关键诊断结论 (自动判断)"

# 找到第一个 X540 的 NUMA 节点
NIC_NUMA=""
for bdf in $X540_BDFS; do
    n=$(cat /sys/bus/pci/devices/0000:$bdf/numa_node 2>/dev/null)
    if [ -n "$n" ]; then
        NIC_NUMA="$n"
        break
    fi
done

if [ -z "$NIC_NUMA" ]; then
    error "无法确定物理 NIC NUMA 节点"
elif [ "$NIC_NUMA" = "-1" ]; then
    warn "物理 NIC NUMA node = -1 (宿主机侧也丢失了 NUMA 信息)"
    warn "可能是 BIOS/ACPI 配置问题，或 NIC 在非 NUMA 感知的 PCIe slot"
else
    info "✅ 物理 NIC 真实 NUMA 节点 = $NIC_NUMA"

    case "$NIC_NUMA" in
        0)
            echo ""
            echo -e "${YELLOW}>>> 调整建议 (NIC 在 NUMA 0):${NC}"
            echo "  客户机内 IO worker (CPU 0-7, NUMA 0) ✅ 已对齐"
            echo "  客户机内 NIC IRQ 应改绑到 CPU 0-7 (NUMA 0)"
            echo "  客户机内 UMEM (NUMA 0) ✅ 已对齐"
            echo ""
            echo "  需要修改:"
            echo "    1. start_af_xdp.sh: IRQ 亲和性从 CPU 8-15 改为 CPU 0-7"
            echo "    2. 但 IO worker 也在 CPU 0-7 → 会与 hardirq 冲突"
            echo "    3. 建议: 减少 IO worker 到 4 个 (CPU 0-3)，IRQ 用 CPU 4-7"
            ;;
        1)
            echo ""
            echo -e "${YELLOW}>>> 调整建议 (NIC 在 NUMA 1):${NC}"
            echo "  客户机内 NIC IRQ (CPU 8-15, NUMA 1) ✅ 已对齐"
            echo "  客户机内 IO worker (CPU 0-7, NUMA 0) ❌ 跨 NUMA"
            echo "  客户机内 UMEM (NUMA 0) ❌ 跨 NUMA DMA"
            echo ""
            echo "  需要修改:"
            echo "    1. main.zig: IO worker 绑到 CPU 8-15 (NUMA 1) 与 IRQ 对齐"
            echo "    2. umem.zig: UMEM 通过 mbind 绑定到 NUMA 1"
            echo "    3. processing worker 可留在 CPU 0-7 (NUMA 0) 做 SHM 转发"
            echo "    4. 宿主机: vCPU pinning 确保客户机 CPU 8-15 → 物理 NUMA 1"
            ;;
        *)
            warn "物理 NIC 在意外 NUMA 节点 $NIC_NUMA，请人工分析"
            ;;
    esac
fi

echo ""
section "诊断完成"
echo "请将以上完整输出发回，以便生成精确的调整命令。"
echo "重点关注:"
echo "  - Section 2: 物理 NIC NUMA 节点"
echo "  - Section 4: 客户机 vCPU pinning 与 numatune"
echo "  - Section 5: 宿主机侧 NIC IRQ 分布"
