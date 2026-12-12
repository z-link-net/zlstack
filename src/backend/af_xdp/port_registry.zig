//! 端口注册表模块
//! 管理端口的所有权和引用计数，维护端口与 BPF 映射之间的同步
const std = @import("std");
const Mutex = @import("../../ipc/uds/app.zig").Mutex;

// 端口来源类型：监听端口或显式注册端口
pub const PortSource = enum {
    listen,
    explicit,
};

pub const PortProtocol = enum {
    tcp,
    udp,

    pub fn mask(self: PortProtocol) u32 {
        return switch (self) {
            .tcp => 1,
            .udp => 2,
        };
    }
};

// 端口所有者标识 (PID + 代际号)
pub const Owner = struct {
    pid: i32,
    generation: u32,
};

// 端口调试状态，显示监听和显式引用的数量
pub const PortDebugState = struct {
    listen_refs: u32,
    explicit_refs: u32,
    protocol_mask: u32 = PortProtocol.tcp.mask(),
};

// 从固定 owner map 播种的记录是 v1 形态。协议掩码
// 因此是可选的，对旧夹具/映射默认使用 TCP。
pub const SeedOwnerState = struct {
    pid: i32,
    generation: u32,
    listen_refs: u32,
    explicit_refs: u32,
    protocol_mask: u32 = PortProtocol.tcp.mask(),
};

const Entry = struct {
    owner: Owner,
    tcp_listen_refs: u32 = 0,
    tcp_explicit_refs: u32 = 0,
    udp_listen_refs: u32 = 0,
    udp_explicit_refs: u32 = 0,
    owner_only: bool = false,
    redirect_owned: bool = false,

    fn total(self: Entry) u32 {
        return self.tcp_listen_refs + self.tcp_explicit_refs + self.udp_listen_refs + self.udp_explicit_refs;
    }

    fn protocolTotal(self: Entry, protocol: PortProtocol) u32 {
        return switch (protocol) {
            .tcp => self.tcp_listen_refs + self.tcp_explicit_refs,
            .udp => self.udp_listen_refs + self.udp_explicit_refs,
        };
    }

    fn protocolMask(self: Entry) u32 {
        var mask: u32 = 0;
        if (self.protocolTotal(.tcp) != 0) mask |= PortProtocol.tcp.mask();
        if (self.protocolTotal(.udp) != 0) mask |= PortProtocol.udp.mask();
        return mask;
    }

    fn debug(self: Entry) PortDebugState {
        return .{
            .listen_refs = self.tcp_listen_refs + self.udp_listen_refs,
            .explicit_refs = self.tcp_explicit_refs + self.udp_explicit_refs,
            .protocol_mask = self.protocolMask(),
        };
    }
};

// BPF Map 操作接口，定义对 BPF 映射的回调函数集合
pub const MapOps = struct {
    ctx: *anyopaque,
    put_redirect: *const fn (ctx: *anyopaque, port: u16, value: u32) anyerror!void,
    claim_redirect: *const fn (ctx: *anyopaque, port: u16, value: u32) anyerror!void,
    del_redirect: *const fn (ctx: *anyopaque, port: u16) anyerror!void,
    put_owner: *const fn (ctx: *anyopaque, port: u16, owner: Owner, state: PortDebugState) anyerror!void,
    claim_owner: *const fn (ctx: *anyopaque, port: u16, owner: Owner, state: PortDebugState) anyerror!void,
    del_owner: *const fn (ctx: *anyopaque, port: u16) anyerror!void,
    iter_owner: *const fn (ctx: *anyopaque, it: *usize, port: *u16, owner: *Owner, state: *PortDebugState) bool,
};

// 端口注册表，维护端口到所有者的映射和引用计数
pub const PortRegistry = struct {
    allocator: std.mem.Allocator,
    ops: MapOps,
    owner: ?Owner,
    entries: std.AutoHashMap(u16, Entry),
    /// App 的 bind/unbind 请求来自相互独立的 UDS worker，而
    /// 注册表拥有一个可变映射和一个 BPF 发布边界。
    /// 序列化状态变更与发布，使并发 App 不会
    /// 与 AutoHashMap 扩容竞争或发布不完整的协议掩码。
    lock: Mutex = .{},

    // 初始化端口注册表
    pub fn init(allocator: std.mem.Allocator, ops: MapOps) PortRegistry {
        return .{
            .allocator = allocator,
            .ops = ops,
            .owner = null,
            .entries = std.AutoHashMap(u16, Entry).init(allocator),
        };
    }

    // 释放注册表资源
    pub fn deinit(self: *PortRegistry) void {
        self.lock.lock();
        defer self.lock.unlock();
        self.entries.deinit();
    }

    // 设置当前所有者
    pub fn beginOwner(self: *PortRegistry, owner: Owner) !void {
        self.lock.lock();
        defer self.lock.unlock();
        self.owner = owner;
    }

    // 获取 TCP 端口：保留 v1 API 语义。
    pub fn acquire(self: *PortRegistry, port: u16, source: PortSource) !void {
        return self.acquireProtocol(port, source, .tcp);
    }

    pub fn acquireProtocol(self: *PortRegistry, port: u16, source: PortSource, protocol: PortProtocol) !void {
        self.lock.lock();
        defer self.lock.unlock();
        const current_owner = self.owner orelse return error.OwnerNotInitialized;
        if (self.entries.getPtr(port)) |entry| {
            const previous = entry.*;
            if (previous.owner_only) return error.PortRollbackFailed;
            var next = previous;
            bump(&next, source, protocol);
            self.ops.put_owner(self.ops.ctx, port, next.owner, next.debug()) catch |err| {
                try self.restorePort(port, previous);
                return err;
            };
            if (previous.protocolMask() != next.protocolMask()) {
                self.ops.put_redirect(self.ops.ctx, port, next.protocolMask()) catch |err| {
                    try self.restorePort(port, previous);
                    return err;
                };
            }
            entry.* = next;
            return;
        }
        const gop = try self.entries.getOrPut(port);
        // 内存中的预留在两个 BPF 声明都成功之前不会发布；
        // 向每个映射插入时使用 BPF_NOEXIST。
        var next = Entry{ .owner = current_owner };
        bump(&next, source, protocol);
        // 零掩码在持久 owner map 中标记未完成的声明。
        // 过期属主清理不得删除带有此标记的重定向。
        var pending = next.debug();
        pending.protocol_mask = 0;
        self.ops.claim_owner(self.ops.ctx, port, next.owner, pending) catch |err| {
            _ = self.entries.remove(port);
            return err;
        };
        self.ops.claim_redirect(self.ops.ctx, port, next.protocolMask()) catch |err| {
            self.ops.del_owner(self.ops.ctx, port) catch {
                next.owner_only = true;
                gop.value_ptr.* = next;
                return error.PortRollbackFailed;
            };
            _ = self.entries.remove(port);
            return err;
        };
        self.ops.put_owner(self.ops.ctx, port, next.owner, next.debug()) catch |err| {
            self.ops.del_redirect(self.ops.ctx, port) catch {
                next.owner_only = true;
                next.redirect_owned = true;
                gop.value_ptr.* = next;
                return error.PortRollbackFailed;
            };
            self.ops.del_owner(self.ops.ctx, port) catch {
                next.owner_only = true;
                gop.value_ptr.* = next;
                return error.PortRollbackFailed;
            };
            _ = self.entries.remove(port);
            return err;
        };
        gop.value_ptr.* = next;
    }

    // 释放 TCP 端口：保留 v1 API 语义。
    pub fn release(self: *PortRegistry, port: u16, source: PortSource) !void {
        return self.releaseProtocol(port, source, .tcp);
    }

    pub fn releaseProtocol(self: *PortRegistry, port: u16, source: PortSource, protocol: PortProtocol) !void {
        self.lock.lock();
        defer self.lock.unlock();
        const entry = self.entries.getPtr(port) orelse return error.UnknownPort;
        const previous = entry.*;
        if (previous.owner_only) {
            var checked = previous;
            try drop(&checked, source, protocol);
            if (entry.redirect_owned) {
                try self.ops.del_redirect(self.ops.ctx, port);
                entry.redirect_owned = false;
            }
            try self.ops.del_owner(self.ops.ctx, port);
            _ = self.entries.remove(port);
            return;
        }
        var next = previous;
        try drop(&next, source, protocol);

        if (next.total() == 0) {
            self.ops.del_owner(self.ops.ctx, port) catch |err| {
                try self.restorePort(port, previous);
                return err;
            };
            self.ops.del_redirect(self.ops.ctx, port) catch |err| {
                try self.restorePort(port, previous);
                return err;
            };
            _ = self.entries.remove(port);
            return;
        }

        self.ops.put_owner(self.ops.ctx, port, next.owner, next.debug()) catch |err| {
            try self.restorePort(port, previous);
            return err;
        };
        self.ops.put_redirect(self.ops.ctx, port, next.protocolMask()) catch |err| {
            try self.restorePort(port, previous);
            return err;
        };
        entry.* = next;
    }

    /// 在允许调用者重试之前恢复两个 BPF 投影。
    fn restorePort(self: *PortRegistry, port: u16, previous: Entry) !void {
        var failed = false;
        self.ops.put_owner(self.ops.ctx, port, previous.owner, previous.debug()) catch {
            failed = true;
        };
        self.ops.put_redirect(self.ops.ctx, port, previous.protocolMask()) catch {
            failed = true;
        };
        if (failed) return error.PortRollbackFailed;
    }

    pub fn releaseAll(self: *PortRegistry) !void {
        self.lock.lock();
        defer self.lock.unlock();
        var it = self.entries.iterator();
        while (it.next()) |kv| {
            try self.ops.del_owner(self.ops.ctx, kv.key_ptr.*);
            if (!kv.value_ptr.owner_only or kv.value_ptr.redirect_owned) try self.ops.del_redirect(self.ops.ctx, kv.key_ptr.*);
        }
        self.entries.clearRetainingCapacity();
    }

    // 清理过期所有者 (检测到 PID 或代际号不匹配则删除)
    pub fn cleanupStaleOwners(self: *PortRegistry) !void {
        self.lock.lock();
        defer self.lock.unlock();
        const active = self.owner orelse return error.OwnerNotInitialized;
        var idx: usize = 0;
        while (true) {
            var port: u16 = 0;
            var owner: Owner = undefined;
            var state: PortDebugState = undefined;
            if (!self.ops.iter_owner(self.ops.ctx, &idx, &port, &owner, &state)) break;
            if (owner.pid == active.pid and owner.generation == active.generation) continue;
            // 只清理「真正死掉」的 owner：若 owner PID 仍存活（例如并发启动的
            // 第二个 daemon 与第一个共存），绝不能删除其重定向/owner 注册，
            // 否则会抹掉运行中 daemon 的端口登记导致间歇性连接拒绝。
            // kill(pid, 0) 仅探测存在性，不发送信号。
            if (owner.pid != 0 and processIsAlive(owner.pid)) continue;
            try self.ops.del_owner(self.ops.ctx, port);
            if (state.protocol_mask != 0) try self.ops.del_redirect(self.ops.ctx, port);
        }
    }

    fn processIsAlive(pid: i32) bool {
        // 0 号信号：仅探测进程存在性，不发送任何信号。
        const rc = std.os.linux.kill(pid, @enumFromInt(0));
        if (rc == 0) return true;
        const kerr = std.os.linux.errno(rc);
        // 只有 ESRCH（进程不存在）才视为可清理；EPERM 等一律保守视为存活，
        // 避免误删并发运行中 daemon 的端口登记。
        return kerr != .SRCH;
    }

    pub fn ensureRedirectRegistered(self: *PortRegistry, port: u16) !void {
        self.lock.lock();
        defer self.lock.unlock();
        const mask = if (self.entries.get(port)) |entry| blk: {
            if (entry.owner_only) return error.PortRollbackFailed;
            break :blk entry.protocolMask();
        } else PortProtocol.tcp.mask();
        try self.ops.put_redirect(self.ops.ctx, port, mask);
    }

    pub fn ensureRedirectRegisteredProtocol(self: *PortRegistry, port: u16, protocol: PortProtocol) !void {
        self.lock.lock();
        defer self.lock.unlock();
        if (self.entries.get(port)) |entry| {
            if (entry.owner_only) return error.PortRollbackFailed;
        }
        try self.ops.put_redirect(self.ops.ctx, port, protocol.mask());
    }

    pub fn debugRef(self: *PortRegistry, port: u16) ?PortDebugState {
        self.lock.lock();
        defer self.lock.unlock();
        const entry = self.entries.get(port) orelse return null;
        return entry.debug();
    }
};

fn bump(entry: *Entry, source: PortSource, protocol: PortProtocol) void {
    switch (protocol) {
        .tcp => switch (source) {
            .listen => entry.tcp_listen_refs += 1,
            .explicit => entry.tcp_explicit_refs += 1,
        },
        .udp => switch (source) {
            .listen => entry.udp_listen_refs += 1,
            .explicit => entry.udp_explicit_refs += 1,
        },
    }
}

fn drop(entry: *Entry, source: PortSource, protocol: PortProtocol) !void {
    switch (protocol) {
        .tcp => switch (source) {
            .listen => {
                if (entry.tcp_listen_refs == 0) return error.RefUnderflow;
                entry.tcp_listen_refs -= 1;
            },
            .explicit => {
                if (entry.tcp_explicit_refs == 0) return error.RefUnderflow;
                entry.tcp_explicit_refs -= 1;
            },
        },
        .udp => switch (source) {
            .listen => {
                if (entry.udp_listen_refs == 0) return error.RefUnderflow;
                entry.udp_listen_refs -= 1;
            },
            .explicit => {
                if (entry.udp_explicit_refs == 0) return error.RefUnderflow;
                entry.udp_explicit_refs -= 1;
            },
        },
    }
}

pub const TestMapOps = struct {
    allocator: std.mem.Allocator,
    redirects: std.AutoHashMap(u16, u32),
    owners: std.AutoHashMap(u16, SeedOwnerState),

    pub fn init(allocator: std.mem.Allocator) TestMapOps {
        return .{
            .allocator = allocator,
            .redirects = std.AutoHashMap(u16, u32).init(allocator),
            .owners = std.AutoHashMap(u16, SeedOwnerState).init(allocator),
        };
    }

    pub fn deinit(self: *TestMapOps) void {
        self.redirects.deinit();
        self.owners.deinit();
    }

    pub fn ops(self: *TestMapOps) MapOps {
        return .{
            .ctx = self,
            .put_redirect = putRedirect,
            .claim_redirect = claimRedirect,
            .del_redirect = delRedirect,
            .put_owner = putOwner,
            .claim_owner = claimOwner,
            .del_owner = delOwner,
            .iter_owner = iterOwner,
        };
    }

    pub fn redirectEntry(self: *TestMapOps, port: u16) !u32 {
        return self.redirects.get(port) orelse error.UnknownPort;
    }

    pub fn hasRedirect(self: *TestMapOps, port: u16) bool {
        return self.redirects.contains(port);
    }

    pub fn hasOwnerState(self: *TestMapOps, port: u16) bool {
        return self.owners.contains(port);
    }

    pub fn seedOwnerState(self: *TestMapOps, port: u16, state: SeedOwnerState) !void {
        try self.owners.put(port, state);
    }

    pub fn seedRedirect(self: *TestMapOps, port: u16, value: u32) !void {
        try self.redirects.put(port, value);
    }

    fn claimRedirect(ctx: *anyopaque, port: u16, value: u32) anyerror!void {
        const self: *TestMapOps = @ptrCast(@alignCast(ctx));
        if (self.redirects.contains(port)) return error.AddressInUse;
        try self.redirects.put(port, value);
    }

    fn claimOwner(ctx: *anyopaque, port: u16, owner: Owner, state: PortDebugState) anyerror!void {
        const self: *TestMapOps = @ptrCast(@alignCast(ctx));
        if (self.owners.contains(port)) return error.AddressInUse;
        try putOwner(ctx, port, owner, state);
    }

    fn putRedirect(ctx: *anyopaque, port: u16, value: u32) anyerror!void {
        const self: *TestMapOps = @ptrCast(@alignCast(ctx));
        try self.redirects.put(port, value);
    }

    fn delRedirect(ctx: *anyopaque, port: u16) anyerror!void {
        const self: *TestMapOps = @ptrCast(@alignCast(ctx));
        _ = self.redirects.remove(port);
    }

    fn putOwner(ctx: *anyopaque, port: u16, owner: Owner, state: PortDebugState) anyerror!void {
        const self: *TestMapOps = @ptrCast(@alignCast(ctx));
        try self.owners.put(port, .{
            .pid = owner.pid,
            .generation = owner.generation,
            .listen_refs = state.listen_refs,
            .explicit_refs = state.explicit_refs,
            .protocol_mask = state.protocol_mask,
        });
    }

    fn delOwner(ctx: *anyopaque, port: u16) anyerror!void {
        const self: *TestMapOps = @ptrCast(@alignCast(ctx));
        _ = self.owners.remove(port);
    }

    fn iterOwner(ctx: *anyopaque, it: *usize, port: *u16, owner: *Owner, state: *PortDebugState) bool {
        const self: *TestMapOps = @ptrCast(@alignCast(ctx));
        var iter = self.owners.iterator();
        var idx: usize = 0;
        while (iter.next()) |kv| {
            if (idx == it.*) {
                port.* = kv.key_ptr.*;
                owner.* = .{
                    .pid = kv.value_ptr.pid,
                    .generation = kv.value_ptr.generation,
                };
                state.* = .{
                    .listen_refs = kv.value_ptr.listen_refs,
                    .explicit_refs = kv.value_ptr.explicit_refs,
                    .protocol_mask = kv.value_ptr.protocol_mask,
                };
                it.* += 1;
                return true;
            }
            idx += 1;
        }
        return false;
    }
};

const FailReleaseOps = struct {
    maps: TestMapOps,
    fail_delete_redirect: bool = false,
    fail_put_redirect: bool = false,
    fail_put_owner: bool = false,
    fail_delete_owner: bool = false,
    fail_finalize_owner: bool = false,

    fn delRedirect(ctx: *anyopaque, port: u16) anyerror!void {
        const self: *FailReleaseOps = @ptrCast(@alignCast(ctx));
        if (self.fail_delete_redirect) {
            self.fail_delete_redirect = false;
            return error.InjectedFailure;
        }
        try self.maps.ops().del_redirect(&self.maps, port);
    }

    fn ops(self: *FailReleaseOps) MapOps {
        return .{
            .ctx = self,
            .put_redirect = putRedirect,
            .claim_redirect = claimRedirect,
            .del_redirect = delRedirect,
            .put_owner = putOwner,
            .claim_owner = claimOwner,
            .del_owner = delOwner,
            .iter_owner = iterOwner,
        };
    }

    fn claimRedirect(ctx: *anyopaque, port: u16, value: u32) anyerror!void {
        const self: *FailReleaseOps = @ptrCast(@alignCast(ctx));
        if (self.fail_put_redirect) {
            self.fail_put_redirect = false;
            return error.InjectedFailure;
        }
        try self.maps.ops().claim_redirect(&self.maps, port, value);
    }
    fn claimOwner(ctx: *anyopaque, port: u16, owner: Owner, state: PortDebugState) anyerror!void {
        const self: *FailReleaseOps = @ptrCast(@alignCast(ctx));
        if (self.fail_put_owner) {
            self.fail_put_owner = false;
            return error.InjectedFailure;
        }
        try self.maps.ops().claim_owner(&self.maps, port, owner, state);
    }
    fn putRedirect(ctx: *anyopaque, port: u16, value: u32) anyerror!void {
        const self: *FailReleaseOps = @ptrCast(@alignCast(ctx));
        if (self.fail_put_redirect) {
            self.fail_put_redirect = false;
            return error.InjectedFailure;
        }
        try self.maps.ops().put_redirect(&self.maps, port, value);
    }
    fn putOwner(ctx: *anyopaque, port: u16, owner: Owner, state: PortDebugState) anyerror!void {
        const self: *FailReleaseOps = @ptrCast(@alignCast(ctx));
        if (self.fail_put_owner or self.fail_finalize_owner) {
            self.fail_put_owner = false;
            self.fail_finalize_owner = false;
            return error.InjectedFailure;
        }
        try self.maps.ops().put_owner(&self.maps, port, owner, state);
    }
    fn delOwner(ctx: *anyopaque, port: u16) anyerror!void {
        const self: *FailReleaseOps = @ptrCast(@alignCast(ctx));
        if (self.fail_delete_owner) {
            self.fail_delete_owner = false;
            return error.InjectedFailure;
        }
        try self.maps.ops().del_owner(&self.maps, port);
    }
    fn iterOwner(ctx: *anyopaque, it: *usize, port: *u16, owner: *Owner, state: *PortDebugState) bool {
        const self: *FailReleaseOps = @ptrCast(@alignCast(ctx));
        return self.maps.ops().iter_owner(&self.maps, it, port, owner, state);
    }
};

test "port_registry: failed UDP release restores both maps and can retry" {
    var fault = FailReleaseOps{ .maps = TestMapOps.init(std.testing.allocator) };
    defer fault.maps.deinit();
    var registry = PortRegistry.init(std.testing.allocator, fault.ops());
    defer registry.deinit();
    try registry.beginOwner(.{ .pid = 123, .generation = 1 });
    try registry.acquireProtocol(18953, .listen, .udp);
    fault.fail_delete_redirect = true;
    try std.testing.expectError(error.InjectedFailure, registry.releaseProtocol(18953, .listen, .udp));
    try std.testing.expect(fault.maps.hasOwnerState(18953));
    try std.testing.expectEqual(PortProtocol.udp.mask(), try fault.maps.redirectEntry(18953));
    try std.testing.expectEqual(@as(u32, 1), registry.debugRef(18953).?.listen_refs);
    try registry.releaseProtocol(18953, .listen, .udp);
    try std.testing.expect(!fault.maps.hasOwnerState(18953));
    try std.testing.expect(!fault.maps.hasRedirect(18953));
    try std.testing.expect(registry.debugRef(18953) == null);
}


test "port_registry: failed shared UDP release restores TCP and UDP mask" {
    var fault = FailReleaseOps{ .maps = TestMapOps.init(std.testing.allocator) };
    defer fault.maps.deinit();
    var registry = PortRegistry.init(std.testing.allocator, fault.ops());
    defer registry.deinit();
    try registry.beginOwner(.{ .pid = 123, .generation = 1 });
    try registry.acquireProtocol(18954, .listen, .tcp);
    try registry.acquireProtocol(18954, .listen, .udp);
    fault.fail_put_redirect = true;
    try std.testing.expectError(error.InjectedFailure, registry.releaseProtocol(18954, .listen, .udp));
    try std.testing.expectEqual(@as(u32, 3), try fault.maps.redirectEntry(18954));
    try std.testing.expectEqual(@as(u32, 2), registry.debugRef(18954).?.listen_refs);
    try std.testing.expectEqual(@as(u32, 2), fault.maps.owners.get(18954).?.listen_refs);
    try registry.releaseProtocol(18954, .listen, .udp);
    try std.testing.expectEqual(PortProtocol.tcp.mask(), try fault.maps.redirectEntry(18954));
    try registry.releaseProtocol(18954, .listen, .tcp);
}


test "port_registry: failed rollback is reported and retains the reference" {
    var fault = FailReleaseOps{ .maps = TestMapOps.init(std.testing.allocator) };
    defer fault.maps.deinit();
    var registry = PortRegistry.init(std.testing.allocator, fault.ops());
    defer registry.deinit();
    try registry.beginOwner(.{ .pid = 123, .generation = 1 });
    try registry.acquireProtocol(18955, .listen, .udp);
    fault.fail_delete_redirect = true;
    fault.fail_put_owner = true;
    try std.testing.expectError(error.PortRollbackFailed, registry.releaseProtocol(18955, .listen, .udp));
    try std.testing.expectEqual(@as(u32, 1), registry.debugRef(18955).?.listen_refs);
    try std.testing.expectEqual(PortProtocol.udp.mask(), try fault.maps.redirectEntry(18955));
}

test "port_registry: failed shared UDP acquire restores existing TCP state" {
    var fault = FailReleaseOps{ .maps = TestMapOps.init(std.testing.allocator) };
    defer fault.maps.deinit();
    var registry = PortRegistry.init(std.testing.allocator, fault.ops());
    defer registry.deinit();
    try registry.beginOwner(.{ .pid = 123, .generation = 1 });
    try registry.acquireProtocol(18956, .listen, .tcp);
    fault.fail_put_redirect = true;
    try std.testing.expectError(error.InjectedFailure, registry.acquireProtocol(18956, .listen, .udp));
    try std.testing.expectEqual(PortProtocol.tcp.mask(), try fault.maps.redirectEntry(18956));
    try std.testing.expectEqual(@as(u32, 1), registry.debugRef(18956).?.listen_refs);
    try std.testing.expectEqual(@as(u32, 1), fault.maps.owners.get(18956).?.listen_refs);
    try registry.acquireProtocol(18956, .listen, .udp);
    try std.testing.expectEqual(@as(u32, 3), try fault.maps.redirectEntry(18956));
    try registry.releaseProtocol(18956, .listen, .udp);
    try registry.releaseProtocol(18956, .listen, .tcp);
}

test "port_registry: first claim protects existing owner and redirect" {
    var maps = TestMapOps.init(std.testing.allocator);
    defer maps.deinit();
    var registry = PortRegistry.init(std.testing.allocator, maps.ops());
    defer registry.deinit();
    try registry.beginOwner(.{ .pid = 123, .generation = 1 });
    try maps.seedOwnerState(18957, .{ .pid = 999, .generation = 3, .listen_refs = 1, .explicit_refs = 0 });
    try maps.seedRedirect(18957, 1);
    try std.testing.expectError(error.AddressInUse, registry.acquireProtocol(18957, .listen, .udp));
    try std.testing.expectEqual(@as(i32, 999), maps.owners.get(18957).?.pid);
    try std.testing.expectEqual(@as(u32, 1), try maps.redirectEntry(18957));
    try std.testing.expect(registry.debugRef(18957) == null);
}

test "port_registry: first claim preserves an orphan redirect" {
    var maps = TestMapOps.init(std.testing.allocator);
    defer maps.deinit();
    var registry = PortRegistry.init(std.testing.allocator, maps.ops());
    defer registry.deinit();
    try registry.beginOwner(.{ .pid = 123, .generation = 1 });
    try maps.seedRedirect(18958, 1);
    try std.testing.expectError(error.AddressInUse, registry.acquireProtocol(18958, .listen, .udp));
    try std.testing.expect(!maps.hasOwnerState(18958));
    try std.testing.expectEqual(@as(u32, 1), try maps.redirectEntry(18958));
    try std.testing.expect(registry.debugRef(18958) == null);
}


test "port_registry: failed first-claim rollback never deletes foreign redirect" {
    var fault = FailReleaseOps{ .maps = TestMapOps.init(std.testing.allocator) };
    defer fault.maps.deinit();
    var registry = PortRegistry.init(std.testing.allocator, fault.ops());
    defer registry.deinit();
    try registry.beginOwner(.{ .pid = 123, .generation = 1 });
    try fault.maps.seedRedirect(18959, PortProtocol.tcp.mask());
    fault.fail_delete_owner = true;
    try std.testing.expectError(error.PortRollbackFailed, registry.acquireProtocol(18959, .listen, .udp));
    try std.testing.expect(fault.maps.hasOwnerState(18959));
    try std.testing.expectError(error.PortRollbackFailed, registry.acquireProtocol(18959, .listen, .udp));
    try std.testing.expectError(error.PortRollbackFailed, registry.ensureRedirectRegistered(18959));
    try std.testing.expectError(error.PortRollbackFailed, registry.ensureRedirectRegisteredProtocol(18959, .udp));
    try std.testing.expectError(error.RefUnderflow, registry.releaseProtocol(18959, .listen, .tcp));
    try registry.releaseProtocol(18959, .listen, .udp);
    try std.testing.expect(!fault.maps.hasOwnerState(18959));
    try std.testing.expectEqual(PortProtocol.tcp.mask(), try fault.maps.redirectEntry(18959));
}

test "port_registry: first UDP registration failure leaves no local claim" {
    var fault = FailReleaseOps{ .maps = TestMapOps.init(std.testing.allocator) };
    defer fault.maps.deinit();
    var registry = PortRegistry.init(std.testing.allocator, fault.ops());
    defer registry.deinit();
    try registry.beginOwner(.{ .pid = 123, .generation = 1 });
    fault.fail_put_owner = true;
    try std.testing.expectError(error.InjectedFailure, registry.acquireProtocol(18960, .listen, .udp));
    try std.testing.expect(!fault.maps.hasOwnerState(18960));
    try std.testing.expect(!fault.maps.hasRedirect(18960));
    try std.testing.expect(registry.debugRef(18960) == null);
    fault.fail_put_redirect = true;
    try std.testing.expectError(error.InjectedFailure, registry.acquireProtocol(18960, .listen, .udp));
    try std.testing.expect(!fault.maps.hasOwnerState(18960));
    try std.testing.expect(!fault.maps.hasRedirect(18960));
    try std.testing.expect(registry.debugRef(18960) == null);
    try registry.acquireProtocol(18960, .listen, .udp);
    try registry.releaseProtocol(18960, .listen, .udp);
}

test "port_registry: two registries do not overwrite an active owner" {
    var maps = TestMapOps.init(std.testing.allocator);
    defer maps.deinit();
    var first = PortRegistry.init(std.testing.allocator, maps.ops());
    defer first.deinit();
    var second = PortRegistry.init(std.testing.allocator, maps.ops());
    defer second.deinit();
    try first.beginOwner(.{ .pid = 123, .generation = 1 });
    try second.beginOwner(.{ .pid = 456, .generation = 1 });
    try first.acquireProtocol(18961, .listen, .udp);
    try std.testing.expectError(error.AddressInUse, second.acquireProtocol(18961, .listen, .udp));
    try std.testing.expectEqual(@as(i32, 123), maps.owners.get(18961).?.pid);
    try first.releaseProtocol(18961, .listen, .udp);
    try second.acquireProtocol(18961, .listen, .udp);
    try second.releaseProtocol(18961, .listen, .udp);
}


test "port_registry: incomplete stale claim cannot delete an existing redirect" {
    var maps = TestMapOps.init(std.testing.allocator);
    defer maps.deinit();
    try maps.seedOwnerState(18962, .{ .pid = 0, .generation = 2, .listen_refs = 1, .explicit_refs = 0, .protocol_mask = 0 });
    try maps.seedRedirect(18962, PortProtocol.tcp.mask());
    var registry = PortRegistry.init(std.testing.allocator, maps.ops());
    defer registry.deinit();
    try registry.beginOwner(.{ .pid = 123, .generation = 1 });
    try registry.cleanupStaleOwners();
    try std.testing.expect(!maps.hasOwnerState(18962));
    try std.testing.expectEqual(PortProtocol.tcp.mask(), try maps.redirectEntry(18962));
}

test "port_registry: finalize and rollback failures retain an owned pending claim" {
    var fault = FailReleaseOps{ .maps = TestMapOps.init(std.testing.allocator) };
    defer fault.maps.deinit();
    var registry = PortRegistry.init(std.testing.allocator, fault.ops());
    defer registry.deinit();
    try registry.beginOwner(.{ .pid = 123, .generation = 1 });
    fault.fail_finalize_owner = true;
    fault.fail_delete_redirect = true;
    try std.testing.expectError(error.PortRollbackFailed, registry.acquireProtocol(18963, .listen, .udp));
    try std.testing.expectEqual(@as(u32, 0), fault.maps.owners.get(18963).?.protocol_mask);
    try std.testing.expectEqual(PortProtocol.udp.mask(), try fault.maps.redirectEntry(18963));
    try std.testing.expectError(error.PortRollbackFailed, registry.acquireProtocol(18963, .listen, .udp));
    try registry.releaseProtocol(18963, .listen, .udp);
    try std.testing.expect(!fault.maps.hasOwnerState(18963));
    try std.testing.expect(!fault.maps.hasRedirect(18963));
}
