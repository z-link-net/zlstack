//! 后端选择与硬件适配模块。
//! 根据后端类型（tap / af_xdp / dpdk）返回对应的 BackendOps 接口表，
//! 并提供物理网卡硬件适配矩阵与后端推荐决策逻辑。

const std = @import("std");
const build_options = @import("build_options");
const cfg = @import("../config.zig");
const trait = @import("trait.zig");
const tap = @import("tap.zig");
const af_xdp = @import("af_xdp.zig");

// 根据后端类型选择对应的 ops 实现
pub fn select(kind: cfg.BackendKind) trait.BackendOps {
    return switch (kind) {
        .tap => tap.ops,
        .af_xdp => af_xdp.ops,
        .dpdk => @import("dpdk.zig").ops,
    };
}

/// 该后端实现是否已编入当前二进制。
/// tap/af_xdp 恒定编入；dpdk 仅在 -Dbackend=dpdk 构建中存在真实实现。
pub fn isCompiledIn(kind: cfg.BackendKind) bool {
    return switch (kind) {
        .tap, .af_xdp => true,
        .dpdk => std.mem.eql(u8, build_options.backend, "dpdk"),
    };
}

/// 读取后端只读能力描述（B3）；未接线 capabilities 时返回保守默认（全不支持/同步）。
/// 只读查询，不改变后端状态。
pub fn capabilitiesOf(ops: trait.BackendOps) trait.BackendCapabilities {
    return if (ops.capabilities) |query| query() else .{};
}

/// 按后端类型读取只读能力描述（B3）。
pub fn capabilities(kind: cfg.BackendKind) trait.BackendCapabilities {
    return capabilitiesOf(select(kind));
}

/// TX 路径退化原因（B3）。
pub const TxDegradationReason = enum {
    /// 无退化：指针批量（sendBatchPkt）路径可用。
    none,
    /// 后端结构上不支持外部内存/指针批量发送，保持复制路径（如 TAP，属正常而非异常退化）。
    external_memory_unsupported,
    /// 后端声明构建支持外部内存但运行未启用，保持复制路径。
    external_memory_disabled,
    /// 后端声明支持且运行启用却未接线指针批量发送（接线缺口），保持复制路径。
    zero_copy_ptr_unwired,
};

/// TX 能力检查决策（B3）。
pub const TxCapabilityDecision = struct {
    /// 是否走指针批量（sendBatchPkt）路径——由接线权威决定，能力描述不重路由此分支。
    use_pointer_batch: bool,
    /// 退化原因（none 表示无退化）。
    reason: TxDegradationReason,
};

/// 只读能力检查：结合后端能力描述与 sendBatchPkt 接线，给出 TX 路径决策与退化原因。
/// 关键不变量：use_pointer_batch 恒等于 has_pointer_batch（不重路由权威分支；DPDK 拷贝入 mbuf 仍走指针路径）。
/// 不启用 scatter-gather；能力不足时保持复制/错误路径并记录退化原因。
pub fn evaluateTxCapability(caps: trait.BackendCapabilities, has_pointer_batch: bool) TxCapabilityDecision {
    if (has_pointer_batch) {
        return .{ .use_pointer_batch = true, .reason = .none };
    }
    if (!caps.external_memory.build_supported) {
        return .{ .use_pointer_batch = false, .reason = .external_memory_unsupported };
    }
    if (!caps.external_memory.runtime_enabled) {
        return .{ .use_pointer_batch = false, .reason = .external_memory_disabled };
    }
    return .{ .use_pointer_batch = false, .reason = .zero_copy_ptr_unwired };
}

/// 硬件支持等级
pub const HardwareTier = enum {
    /// Tier 1: 原生支持 AF_XDP 零拷贝 (XDP_ZEROCOPY 硬件 DMA)
    tier1_af_xdp_zerocopy,
    /// Tier 2: 支持原生驱动 XDP，但通常仅支持 XDP_COPY 拷贝模式
    tier2_af_xdp_copy,
    /// Tier 3: 仅支持 Generic XDP (SKB 模式)
    tier3_af_xdp_generic,
    /// DPDK 专用旁路驱动 (VFIO / UIO 模式)
    dpdk_bypass,
    /// 虚拟回环 / TAP 设备
    virtual_tap,
    /// 未知硬件 / 驱动
    unknown,
};

/// 驱动适配能力详情
pub const DriverCapability = struct {
    driver_name: []const u8,
    tier: HardwareTier,
    recommended_backend: trait.BackendKind,
    description: []const u8,
};

/// 生产级硬件驱动适配矩阵
pub const HARDWARE_MATRIX = [_]DriverCapability{
    // Intel 10G/40G/100G 系列 (Tier 1 硬件零拷贝)
    .{ .driver_name = "ixgbe", .tier = .tier1_af_xdp_zerocopy, .recommended_backend = .af_xdp, .description = "Intel 10GbE (82599/X540/X550): 支持 AF_XDP 硬件零拷贝与 DPDK" },
    .{ .driver_name = "i40e", .tier = .tier1_af_xdp_zerocopy, .recommended_backend = .af_xdp, .description = "Intel 40GbE (X710/XL710): 支持 AF_XDP 硬件零拷贝与 DPDK" },
    .{ .driver_name = "ice", .tier = .tier1_af_xdp_zerocopy, .recommended_backend = .af_xdp, .description = "Intel 100GbE (E810): 完整支持 AF_XDP 零拷贝与 DPDK" },
    .{ .driver_name = "igb", .tier = .tier1_af_xdp_zerocopy, .recommended_backend = .af_xdp, .description = "Intel 1GbE (I350/82575): 支持 AF_XDP 零拷贝" },
    // Mellanox / NVIDIA 系列 (Tier 1 硬件零拷贝)
    .{ .driver_name = "mlx5_core", .tier = .tier1_af_xdp_zerocopy, .recommended_backend = .af_xdp, .description = "Mellanox ConnectX-4/5/6/7: 原生硬件 UMEM 零拷贝，极佳线速吞吐" },
    // Netronome SmartNIC
    .{ .driver_name = "nfp", .tier = .tier1_af_xdp_zerocopy, .recommended_backend = .af_xdp, .description = "Netronome SmartNIC: 支持硬件零拷贝" },
    // DPDK 专用绑定驱动
    .{ .driver_name = "vfio-pci", .tier = .dpdk_bypass, .recommended_backend = .dpdk, .description = "Linux VFIO PCI: 生产级安全 IOMMU 零拷贝旁路通道，首选 DPDK 模式" },
    .{ .driver_name = "uio_pci_generic", .tier = .dpdk_bypass, .recommended_backend = .dpdk, .description = "UIO 通用驱动: DPDK 备选用户态驱动" },
    .{ .driver_name = "igb_uio", .tier = .dpdk_bypass, .recommended_backend = .dpdk, .description = "DPDK igb_uio 内核模块: DPDK 经典旁路驱动" },
    // 虚拟化与通用网卡 (Tier 2 拷贝模式，若追求极高吞吐推荐切换 DPDK)
    .{ .driver_name = "virtio_net", .tier = .tier2_af_xdp_copy, .recommended_backend = .af_xdp, .description = "KVM VirtIO: 支持原生 XDP COPY 模式；若需极限吞吐推荐切换至 DPDK (vfio-pci)" },
    .{ .driver_name = "veth", .tier = .tier2_af_xdp_copy, .recommended_backend = .af_xdp, .description = "Virtual Ethernet: 容器网络互通，仅支持 XDP COPY" },
    .{ .driver_name = "tun", .tier = .virtual_tap, .recommended_backend = .tap, .description = "TUN/TAP 虚拟设备: 适用于开发调试与单元集成测试" },
    .{ .driver_name = "bnxt_en", .tier = .tier2_af_xdp_copy, .recommended_backend = .af_xdp, .description = "Broadcom NetXtreme-E: 原生 XDP 支持" },
    .{ .driver_name = "r8169", .tier = .tier2_af_xdp_copy, .recommended_backend = .af_xdp, .description = "Realtek PCIe GbE: 桌面/低端千兆网卡，仅支持 XDP COPY" },
};

/// 根据网卡驱动名称查找硬件适配能力
pub fn lookupDriver(driver_name: []const u8) DriverCapability {
    for (HARDWARE_MATRIX) |item| {
        if (std.mem.eql(u8, item.driver_name, driver_name)) {
            return item;
        }
    }
    return .{
        .driver_name = driver_name,
        .tier = .unknown,
        .recommended_backend = .af_xdp,
        .description = "未知网卡驱动：默认尝试 AF_XDP，若无零拷贝支持可评估 DPDK",
    };
}

/// 根据网卡驱动智能推荐最优后端类型
pub fn recommendBackend(driver_name: []const u8) trait.BackendKind {
    return lookupDriver(driver_name).recommended_backend;
}

test "select: backend availability follows build option" {
    const testing = std.testing;
    try testing.expect(isCompiledIn(.tap));
    try testing.expect(isCompiledIn(.af_xdp));
    try testing.expectEqual(std.mem.eql(u8, build_options.backend, "dpdk"), isCompiledIn(.dpdk));
}

test "select: HARDWARE_MATRIX lookup and recommendations" {
    const testing = std.testing;

    // 验证 Tier 1 驱动推荐 AF_XDP
    const ixgbe_cap = lookupDriver("ixgbe");
    try testing.expectEqual(HardwareTier.tier1_af_xdp_zerocopy, ixgbe_cap.tier);
    try testing.expectEqual(trait.BackendKind.af_xdp, ixgbe_cap.recommended_backend);

    const mlx5_cap = lookupDriver("mlx5_core");
    try testing.expectEqual(HardwareTier.tier1_af_xdp_zerocopy, mlx5_cap.tier);
    try testing.expectEqual(trait.BackendKind.af_xdp, mlx5_cap.recommended_backend);

    // 验证 DPDK 专用驱动推荐 DPDK
    const vfio_cap = lookupDriver("vfio-pci");
    try testing.expectEqual(HardwareTier.dpdk_bypass, vfio_cap.tier);
    try testing.expectEqual(trait.BackendKind.dpdk, vfio_cap.recommended_backend);

    const uio_cap = lookupDriver("uio_pci_generic");
    try testing.expectEqual(HardwareTier.dpdk_bypass, uio_cap.tier);
    try testing.expectEqual(trait.BackendKind.dpdk, uio_cap.recommended_backend);

    // 验证 VirtIO 驱动分级
    const virtio_cap = lookupDriver("virtio_net");
    try testing.expectEqual(HardwareTier.tier2_af_xdp_copy, virtio_cap.tier);

    // 验证未知驱动降级为 unknown
    const unk_cap = lookupDriver("some_custom_driver");
    try testing.expectEqual(HardwareTier.unknown, unk_cap.tier);
}

test "select: evaluateTxCapability preserves pointer-batch branch and annotates degradation" {
    const testing = std.testing;
    const af = trait.BackendCapabilities{
        .contiguous_frame = .{ .build_supported = true, .runtime_enabled = true },
        .external_memory = .{ .build_supported = true, .runtime_enabled = true },
        .completion = .async_completion_ring,
    };
    // AF_XDP：指针批量接线→use_pointer_batch=true，无退化（不重路由）。
    const d_af = evaluateTxCapability(af, true);
    try testing.expect(d_af.use_pointer_batch);
    try testing.expectEqual(TxDegradationReason.none, d_af.reason);

    // TAP：无指针批量+外部内存不支持→复制路径，原因=结构不支持（正常）。
    const tap_caps = trait.BackendCapabilities{ .contiguous_frame = .{ .build_supported = true, .runtime_enabled = true } };
    const d_tap = evaluateTxCapability(tap_caps, false);
    try testing.expect(!d_tap.use_pointer_batch);
    try testing.expectEqual(TxDegradationReason.external_memory_unsupported, d_tap.reason);

    // 接线缺口：声明支持+运行启用却无指针批量→退化原因=zero_copy_ptr_unwired。
    const d_gap = evaluateTxCapability(af, false);
    try testing.expect(!d_gap.use_pointer_batch);
    try testing.expectEqual(TxDegradationReason.zero_copy_ptr_unwired, d_gap.reason);

    // 运行未启用：构建支持但 runtime_enabled=false→退化原因=external_memory_disabled。
    const disabled = trait.BackendCapabilities{ .external_memory = .{ .build_supported = true, .runtime_enabled = false } };
    const d_dis = evaluateTxCapability(disabled, false);
    try testing.expect(!d_dis.use_pointer_batch);
    try testing.expectEqual(TxDegradationReason.external_memory_disabled, d_dis.reason);

    // DPDK 反例：指针批量接线但外部内存不支持（拷贝入 mbuf）→仍走指针路径，不重路由。
    const dpdk_caps = trait.BackendCapabilities{ .external_memory = .{ .build_supported = false, .runtime_enabled = false } };
    const d_dpdk = evaluateTxCapability(dpdk_caps, true);
    try testing.expect(d_dpdk.use_pointer_batch);
    try testing.expectEqual(TxDegradationReason.none, d_dpdk.reason);
}

test "select: capabilitiesOf reads backend posture and falls back when unwired" {
    const testing = std.testing;
    // 未接线 capabilities→保守默认（复用 tap 函数指针，仅读 .capabilities 不调用）。
    const unwired = trait.BackendOps{
        .init = tap.init,
        .deinit = tap.deinit,
        .send = tap.send,
        .recv = tap.recv,
        .sendBatch = tap.sendBatch,
        .recvBatch = tap.recvBatch,
        .poll = tap.poll,
        .stats = tap.stats,
    };
    try testing.expect(!capabilitiesOf(unwired).external_memory.build_supported);
    try testing.expectEqual(trait.CompletionSemantics.synchronous, capabilitiesOf(unwired).completion);
    // TAP：外部内存不支持+同步完成+连续帧支持。
    const tap_caps = capabilities(.tap);
    try testing.expect(!tap_caps.external_memory.build_supported);
    try testing.expectEqual(trait.CompletionSemantics.synchronous, tap_caps.completion);
    try testing.expect(tap_caps.contiguous_frame.build_supported);
    // AF_XDP：外部内存构建支持+异步完成环。
    const af_caps = capabilities(.af_xdp);
    try testing.expect(af_caps.external_memory.build_supported);
    try testing.expectEqual(trait.CompletionSemantics.async_completion_ring, af_caps.completion);
}
