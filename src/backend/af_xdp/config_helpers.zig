//! AF_XDP 配置辅助函数
//! 提供队列 ID、唤醒间隔、UMEM 大小、XDP 标志等配置的解析和转换
const std = @import("std");
const config_access = @import("../../config_access.zig");
const types_mod = @import("types.zig");

// 从环境变量或配置中解析队列 ID
pub fn parseQueueId() ?u32 {
    const env_val = std.c.getenv("ZLSTACK_QUEUE_ID");
    if (env_val) |ptr| {
        const slice = std.mem.span(ptr);
        if (std.fmt.parseInt(u32, slice, 10)) |q| {
            return q;
        } else |_| {}
    }
    return config_access.get().af_xdp_queue;
}

// 解析唤醒间隔配置
pub fn parseWakeupIntervalUs() u32 {
    return config_access.get().af_xdp_wakeup_us;
}

// 解析 UMEM 大小，支持巨页对齐
pub fn parseUmemBytes() usize {
    var bytes = config_access.get().af_xdp_umem_bytes;
    if (config_access.get().af_xdp_hugepages) {
        bytes = (bytes + 0x1FFFFF) & ~@as(usize, 0x1FFFFF);
    }
    return bytes;
}

// 解析 XDP 绑定标志，合并 need_wakeup 配置与 zero_copy 推导
pub fn parseXdpFlags() u16 {
    var flags: u16 = config_access.get().af_xdp_bind_flags;
    // P0-fix: 策略为 require 时强制置位 XDP_ZEROCOPY，否则 zero_copy=true 时默认尝试 XDP_ZEROCOPY
    if (config_access.get().af_xdp_zc_policy == .require) {
        flags = (flags & ~types_mod.XDP_COPY) | types_mod.XDP_ZEROCOPY;
    } else if (config_access.get().zero_copy and (flags & (types_mod.XDP_COPY | types_mod.XDP_ZEROCOPY)) == 0) {
        flags |= types_mod.XDP_ZEROCOPY;
    }
    if (config_access.get().af_xdp_use_need_wakeup) {
        flags |= types_mod.XDP_USE_NEED_WAKEUP;
    }
    return flags;
}

// 根据 TX 拷贝长度计算统计桶索引
pub inline fn txCopyBucketIndex(len: usize) u8 {
    if (len <= 64) return 0;
    if (len <= 128) return 1;
    if (len <= 512) return 2;
    return 3;
}
