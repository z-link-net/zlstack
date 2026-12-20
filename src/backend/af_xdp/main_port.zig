//! AF_XDP 端口注册 / BPF map 交互辅助（从 af_xdp/main.zig 拆分）
//! 负责 redirect map、owner-state map 的增删改查与 PortRegistry 回调装配，
//! 以及 xdp_config map 的运行期写入。这些函数只依赖 bpf/config/port_registry，
//! 不触碰 poll/UMEM 热路径状态，因此可独立成模块。
const std = @import("std");
const bootstrap = @import("../../runtime/core/bootstrap.zig");
const bpf = @import("bpf.zig");
const port_registry = @import("port_registry.zig");
const pin_paths = @import("pin_paths.zig");
const swallowed = @import("../../common/swallowed.zig");

var g_owner_generation: std.atomic.Value(u32) = std.atomic.Value(u32).init(0);

// 生成下一个所有者标识 (当前 PID + 递增代际号)
pub fn nextOwner() port_registry.Owner {
    return .{
        .pid = std.os.linux.getpid(),
        .generation = g_owner_generation.fetchAdd(1, .monotonic) + 1,
    };
}

fn putRedirectMap(ctx: *anyopaque, port: u16, value: u32) anyerror!void {
    _ = ctx;
    const ports_map_pin = pin_paths.portsMapPin();
    std.log.info("putRedirectMap: port={} value={} map={s}", .{ port, value, ports_map_pin });
    const map_fd = try bpf.openPinnedMap(ports_map_pin);
    defer _ = std.os.linux.close(map_fd);

    const key: u32 = port;
    try bpf.bpfMapUpdateElem(map_fd, &key, &value, 0);
    std.log.info("putRedirectMap: success port={} added to redirect map", .{port});
}

fn claimRedirectMap(ctx: *anyopaque, port: u16, value: u32) anyerror!void {
    _ = ctx;
    const path = pin_paths.portsMapPin();
    const fd = try bpf.openPinnedMap(path);
    defer _ = std.os.linux.close(fd);
    const key: u32 = port;
    try bpf.bpfMapInsertElem(fd, &key, &value);
}

fn delRedirectMap(ctx: *anyopaque, port: u16) anyerror!void {
    _ = ctx;
    const ports_map_pin = pin_paths.portsMapPin();
    try bpf.unregisterPortInPinnedMap(port, ports_map_pin);
}

fn putOwnerState(ctx: *anyopaque, port: u16, owner: port_registry.Owner, state: port_registry.PortDebugState) anyerror!void {
    _ = ctx;
    try bpf.registerPortOwnerState(port, pin_paths.ownerStateMapPin(), .{
        .pid = owner.pid,
        .generation = owner.generation,
        .listen_refs = state.listen_refs,
        .explicit_refs = state.explicit_refs,
        .protocol_mask = state.protocol_mask,
    });
}

fn claimOwnerState(ctx: *anyopaque, port: u16, owner: port_registry.Owner, state: port_registry.PortDebugState) anyerror!void {
    _ = ctx;
    const fd = try bpf.openPinnedMap(pin_paths.ownerStateMapPin());
    defer _ = std.os.linux.close(fd);
    const key: u32 = port;
    const value = bpf.PortOwnerState{
        .pid = owner.pid,
        .generation = owner.generation,
        .listen_refs = state.listen_refs,
        .explicit_refs = state.explicit_refs,
        .protocol_mask = state.protocol_mask,
    };
    try bpf.bpfMapInsertElem(fd, &key, &value);
}

fn delOwnerState(ctx: *anyopaque, port: u16) anyerror!void {
    _ = ctx;
    try bpf.unregisterPortOwnerState(port, pin_paths.ownerStateMapPin());
}

fn iterOwnerState(ctx: *anyopaque, it: *usize, port: *u16, owner: *port_registry.Owner, state: *port_registry.PortDebugState) bool {
    _ = ctx;
    var owner_state: bpf.PortOwnerState = undefined;
    const ok = bpf.iteratePortOwnerState(pin_paths.ownerStateMapPin(), it, port, &owner_state) catch return false;
    if (!ok) return false;

    owner.* = .{
        .pid = owner_state.pid,
        .generation = owner_state.generation,
    };
    state.* = .{
        .listen_refs = owner_state.listen_refs,
        .explicit_refs = owner_state.explicit_refs,
        .protocol_mask = owner_state.protocol_mask,
    };
    return true;
}

pub fn makePortRegistry() port_registry.PortRegistry {
    return port_registry.PortRegistry.init(std.heap.c_allocator, .{
        .ctx = undefined,
        .put_redirect = putRedirectMap,
        .claim_redirect = claimRedirectMap,
        .del_redirect = delRedirectMap,
        .put_owner = putOwnerState,
        .claim_owner = claimOwnerState,
        .del_owner = delOwnerState,
        .iter_owner = iterOwnerState,
    });
}

pub fn updateXdpConfig(port: u16, queue_count: u32, base_queue: u32) bool {
    std.log.info("updateXdpConfig called: port={} queue_count={} base_queue={}", .{ port, queue_count, base_queue });
    const config_path = pin_paths.configMapPin();
    const fd = bpf.bpfObjGet(config_path) catch {
        std.log.warn("updateXdpConfig: bpfObjGet failed for {s}", .{config_path});

        // 兼容旧的/未预热的挂载状态：
        // xdp_config 仅承载运行时提示配置，不应阻断监听启动。
        return true;
    };
    defer _ = std.os.linux.close(fd);

    var key: u32 = 0;
    var value: u32 = port;
    bpf.bpfMapUpdateElem(fd, &key, &value, 0) catch {
        swallowed.note(.backend_best_effort);
    };

    key = 1;
    value = queue_count;
    bpf.bpfMapUpdateElem(fd, &key, &value, 0) catch {
        swallowed.note(.backend_best_effort);
    };

    key = 2;
    value = base_queue;
    bpf.bpfMapUpdateElem(fd, &key, &value, 0) catch {
        swallowed.note(.backend_best_effort);
    };

    key = 3;
    const software_rss: u32 = if (bootstrap.config().af_xdp_software_rss) 1 else 0;
    value = software_rss;
    bpf.bpfMapUpdateElem(fd, &key, &value, 0) catch {
        swallowed.note(.backend_best_effort);
    };

    // key 4 = XDP 对 QUIC 1-RTT 短头的选片策略（与 plugin_af_xdp.c 的枚举对齐）：
    //   2（默认）= 沿用硬件 RSS 队列，与建连 Initial 同源，跨片归属交给 CID 登记表；
    //   1        = 旧公式“DCID[0]&1 + 端口奇偶”，已知缺陷（把 1-RTT 投给并未持有
    //              该连接的 shard，单连接压测整轮零请求），仅供 A/B 复现。
    // 显式写入而不是依赖 map 零值，避免“谁来拥有这个开关”含糊不清。
    key = 4;
    const steering_env = std.c.getenv("ZLSTACK_XDP_QUIC_SHORT_STEERING");
    const steering: u32 = if (steering_env) |p| (if (std.mem.eql(u8, std.mem.span(p), "legacy")) 1 else 2) else 2;
    value = steering;
    bpf.bpfMapUpdateElem(fd, &key, &value, 0) catch {
        swallowed.note(.backend_best_effort);
    };

    std.log.info("updateXdpConfig: port={} queue_count={} base_queue={} software_rss={} quic_short_steering={}", .{ port, queue_count, base_queue, software_rss, steering });
    return true;
}
