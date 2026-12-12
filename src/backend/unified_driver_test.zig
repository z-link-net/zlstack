//! zlstack: 统一网卡驱动单态化引擎单元测试 (P2)

const std = @import("std");
const zabi = @import("zlstack_abi");
const PacketDesc = zabi.backend_desc.PacketDesc;
const PacketFlags = zabi.backend_desc.PacketFlags;
const engine = @import("engine.zig");
const NicQueueEngine = engine.NicQueueEngine;
const mempool = @import("mempool.zig");
const PacketMemPool = mempool.PacketMemPool;
const AfXdpEngineDriver = @import("af_xdp/engine_driver.zig").AfXdpEngineDriver;
const DpdkEngineDriver = @import("dpdk/engine_driver.zig").DpdkEngineDriver;

test "NicQueueEngine: compile-time monomorphization and interface verification" {
    // 验证 NicQueueEngine 泛型对 AfXdpEngineDriver 的编译期单态化与类型健全性
    const AfXdpEngine = NicQueueEngine(AfXdpEngineDriver);
    try std.testing.expect(@hasDecl(AfXdpEngine, "rxBurst"));
    try std.testing.expect(@hasDecl(AfXdpEngine, "txBurst"));
    try std.testing.expect(@hasDecl(AfXdpEngine, "refillSlots"));
    try std.testing.expect(@hasDecl(AfXdpEngine, "reapTxCompletions"));
    try std.testing.expect(@hasDecl(AfXdpEngine, "flushTx"));
    try std.testing.expect(@hasDecl(AfXdpEngine, "getSlice"));

    // 验证 NicQueueEngine 泛型对 DpdkEngineDriver 的编译期单态化与类型健全性
    const DpdkEngine = NicQueueEngine(DpdkEngineDriver);
    try std.testing.expect(@hasDecl(DpdkEngine, "rxBurst"));
    try std.testing.expect(@hasDecl(DpdkEngine, "txBurst"));
    try std.testing.expect(@hasDecl(DpdkEngine, "refillSlots"));
    try std.testing.expect(@hasDecl(DpdkEngine, "reapTxCompletions"));
    try std.testing.expect(@hasDecl(DpdkEngine, "flushTx"));
    try std.testing.expect(@hasDecl(DpdkEngine, "getSlice"));
}

test "DpdkEngineDriver: slot lifecycle simulation" {
    var driver = DpdkEngineDriver.init(0, 0, 0, null);
    try std.testing.expectEqual(@as(u32, DpdkEngineDriver.MAX_SLOTS), driver.free_count);

    // 验证初始状态下所有槽位可用
    const s0 = driver.allocSlot(undefined);
    try std.testing.expect(s0 != null);
    try std.testing.expectEqual(@as(u32, DpdkEngineDriver.MAX_SLOTS - 1), driver.free_count);

    driver.freeSlot(s0.?);
    try std.testing.expectEqual(@as(u32, DpdkEngineDriver.MAX_SLOTS), driver.free_count);
}
