//! DPDK 后端编译测试模块
//! 验证 DPDK 相关模块在编译时的正确性，
//! 仅在后端配置为 dpdk 时导入 DPDK 类型模块。

const std = @import("std");
const build_options = @import("build_options");
const is_dpdk = std.mem.eql(u8, build_options.backend, "dpdk");

comptime {
    _ = @import("../backend/dpdk/counters.zig");
    if (is_dpdk) {
        _ = @import("../backend/dpdk/types.zig");
    }
}
