//! 后端 trait 接口测试模块
//! 验证 BackendStats 默认值、BackendOps 对 TAP 和 AF_XDP 后端的包装正确性。

const std = @import("std");
const trait = @import("../backend/trait.zig");
const tap = @import("../backend/tap.zig");
const af_xdp = @import("../backend/af_xdp.zig");
const runtime = @import("../runtime/core/init.zig");
const af_xdp_probe = @import("support/af_xdp_probe.zig");

extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern "c" fn unsetenv(name: [*:0]const u8) c_int;

// 验证 BackendStats 默认值均为零
test "backend_trait: BackendStats default values are zero" {
    const stats = trait.BackendStats{};
    try std.testing.expectEqual(@as(usize, 0), stats.tx_pkts);
    try std.testing.expectEqual(@as(usize, 0), stats.rx_pkts);
    try std.testing.expect(!stats.init_ok);
}

test "backend_trait: BackendOps trait can wrap TAP backend" {
    runtime.shutdown();
    defer runtime.shutdown();

    try tap.init();
    defer tap.deinit();

    const ops = trait.BackendOps{
        .init = tap.init,
        .deinit = tap.deinit,
        .send = tap.send,
        .recv = tap.recv,
        .poll = tap.poll,
        .stats = tap.stats,
        .sendBatch = tap.sendBatch,
        .recvBatch = tap.recvBatch,
    };

    const stats = ops.stats();
    try std.testing.expect(stats.init_ok);
}

test "backend_trait: backend capabilities declare build/runtime posture" {
    // TAP：连续帧支持+启用，无外部内存/checksum 卸载，同步完成。
    const tap_caps = tap.capabilities();
    try std.testing.expect(tap_caps.contiguous_frame.build_supported);
    try std.testing.expect(tap_caps.contiguous_frame.runtime_enabled);
    try std.testing.expect(!tap_caps.external_memory.build_supported);
    try std.testing.expect(!tap_caps.checksum_offload.build_supported);
    try std.testing.expectEqual(trait.CompletionSemantics.synchronous, tap_caps.completion);
    // AF_XDP：连续帧+外部内存支持+启用，异步完成环（checksum 运行态随 config，仅断言构建支持）。
    const af_caps = af_xdp.capabilities();
    try std.testing.expect(af_caps.contiguous_frame.build_supported);
    try std.testing.expect(af_caps.external_memory.build_supported);
    try std.testing.expect(af_caps.external_memory.runtime_enabled);
    try std.testing.expect(af_caps.checksum_offload.build_supported);
    try std.testing.expectEqual(trait.CompletionSemantics.async_completion_ring, af_caps.completion);
    // ops 接线：capabilities 函数指针非空（select.capabilitiesOf 依赖此接线）。
    try std.testing.expect(tap.ops.capabilities != null);
    try std.testing.expect(af_xdp.ops.capabilities != null);
}

test "backend_trait: BackendOps trait can wrap AF_XDP backend in sim mode" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    runtime.shutdown();
    defer runtime.shutdown();

    const config_mod = @import("../config.zig");
    config_mod.global.enable_af_xdp = true;
    config_mod.global.af_xdp_sim = true;
    _ = setenv("ZLSTACK_ENABLE_AF_XDP", "1", 1);
    _ = setenv("ZLSTACK_AF_XDP_SIM", "1", 1);
    defer {
        config_mod.global.enable_af_xdp = false;
        config_mod.global.af_xdp_sim = false;
        _ = unsetenv("ZLSTACK_ENABLE_AF_XDP");
        _ = unsetenv("ZLSTACK_AF_XDP_SIM");
        af_xdp.deinit();
    }

    try af_xdp.init();

    const ops = trait.BackendOps{
        .init = af_xdp.init,
        .deinit = af_xdp.deinit,
        .send = af_xdp.send,
        .recv = af_xdp.recv,
        .poll = af_xdp.poll,
        .stats = af_xdp.stats,
        .sendBatch = af_xdp.sendBatch,
        .recvBatch = af_xdp.recvBatch,
    };

    const stats = ops.stats();
    try std.testing.expect(stats.init_ok);
}
