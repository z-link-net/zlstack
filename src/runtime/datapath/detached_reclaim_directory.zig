//! QueueOwner 侧用于 detached TX 的 PacketBuf sidecar。
//!
//! 分离账本保持纯值语义。该目录为进程本地，持有稀疏终端恢复所用的唯一
//! PacketBuf 关联，且仅在所有物理 owner 回收其条目后才被销毁。
const std = @import("std");
const detached = @import("../../io/detached_tx_ledger.zig");
const zlink = @import("zlink");

pub const DirectoryError = error{
    InvalidCapacity,
    CapacityFull,
    InvalidToken,
    StaleReservation,
    AlreadyBound,
    NotBound,
    WitnessMismatch,
    WrongPhysicalOwner,
    ActiveEntries,
    ClosedDirectory,
    IdentityExhausted,
};

pub const Reservation = struct {
    directory: *DetachedReclaimDirectory,
    token: u64,
};

pub const Resolved = struct {
    token: u64,
    packet: *zlink.buffer.PacketBuf,
    handle: detached.DetachedTxHandle,
    witness: detached.DetachedTxWitnessMetadata,
};

const Entry = struct {
    occupied: bool = false,
    token: u64 = 0,
    packet: ?*zlink.buffer.PacketBuf = null,
    handle: ?detached.DetachedTxHandle = null,
    witness: ?detached.DetachedTxWitnessMetadata = null,
};

pub const DetachedReclaimDirectory = struct {
    allocator: std.mem.Allocator,
    entries: []Entry,
    mutex: std.atomic.Mutex = .unlocked,
    next_token: u64 = 0,
    active_count: usize = 0,
    closed: bool = false,

    pub fn init(allocator: std.mem.Allocator, capacity: usize) !DetachedReclaimDirectory {
        if (capacity == 0) return error.InvalidCapacity;
        const entries = try allocator.alloc(Entry, capacity);
        for (entries) |*entry| entry.* = .{};
        return .{ .allocator = allocator, .entries = entries };
    }

    pub fn deinit(self: *DetachedReclaimDirectory) DirectoryError!void {
        self.lock();
        defer self.unlock();
        if (self.closed) return;
        if (self.active_count != 0) return error.ActiveEntries;
        self.allocator.free(self.entries);
        self.entries = &.{};
        self.closed = true;
    }

    /// 在转移源完成权之前预留存储。
    /// 因此失败时源租约仍完全保有权威。
    pub fn reserve(self: *DetachedReclaimDirectory, packet: *zlink.buffer.PacketBuf) DirectoryError!Reservation {
        self.lock();
        defer self.unlock();
        if (self.closed) return error.ClosedDirectory;
        var free_entry: ?*Entry = null;
        for (self.entries) |*entry| {
            if (!entry.occupied) {
                free_entry = entry;
                break;
            }
        }
        const entry = free_entry orelse return error.CapacityFull;
        const token = self.nextTokenLocked() catch return error.IdentityExhausted;
        entry.* = .{ .occupied = true, .token = token, .packet = packet };
        self.active_count += 1;
        return .{ .directory = self, .token = token };
    }

    /// 在账本生成稳定句柄后绑定预预留的 sidecar；
    /// 该操作不分配内存，且必须先于 detach 发布。
    pub fn bind(
        self: *DetachedReclaimDirectory,
        reservation: Reservation,
        handle: detached.DetachedTxHandle,
        witness: detached.DetachedTxWitnessMetadata,
    ) DirectoryError!void {
        if (reservation.directory != self or reservation.token == 0 or
            witness.packet_buf_reclaim_ticket != reservation.token)
            return error.InvalidToken;
        self.lock();
        defer self.unlock();
        if (self.closed) return error.ClosedDirectory;
        const entry = self.entryForTokenLocked(reservation.token) orelse return error.StaleReservation;
        if (entry.handle != null or entry.witness != null) return error.AlreadyBound;
        if (!packetMatchesStaticWitness(entry.packet.?, witness)) return error.WitnessMismatch;
        entry.handle = handle;
        entry.witness = witness;
    }

    /// 只回滚尚未绑定/发布的预留。已绑定
    /// 条目在所有失败中保留，直到物理属主真正回收。
    pub fn rollbackReservation(self: *DetachedReclaimDirectory, reservation: Reservation) DirectoryError!void {
        if (reservation.directory != self or reservation.token == 0) return error.InvalidToken;
        self.lock();
        defer self.unlock();
        const entry = self.entryForTokenLocked(reservation.token) orelse return error.StaleReservation;
        if (entry.handle != null or entry.witness != null) return error.AlreadyBound;
        entry.* = .{};
        self.active_count -= 1;
    }

    /// 从回调实际的 PacketBuf 指针恢复稳定句柄。
    /// 绝不从 buffer_id 重建指针；目录拥有该
    /// 指针，并将回调对象与已存 sidecar 比较。
    pub fn findByPacketWitness(
        self: *DetachedReclaimDirectory,
        packet: *zlink.buffer.PacketBuf,
        buffer_generation: u32,
        lease_id: u64,
        physical_owner_core: u16,
    ) DirectoryError!?detached.DetachedTxHandle {
        self.lock();
        defer self.unlock();
        var found: ?detached.DetachedTxHandle = null;
        for (self.entries) |*entry| {
            if (!entry.occupied or entry.packet != packet) continue;
            const witness = entry.witness orelse continue;
            if (witness.buffer_generation != buffer_generation or witness.lease_id != lease_id or
                (witness.physical_owner_core != std.math.maxInt(u16) and
                    witness.physical_owner_core != physical_owner_core)) continue;
            const handle = entry.handle orelse continue;
            if (found != null) return error.WitnessMismatch;
            found = handle;
        }
        return found;
    }

    pub fn resolve(
        self: *DetachedReclaimDirectory,
        handle: detached.DetachedTxHandle,
    ) DirectoryError!Resolved {
        const snapshot = handle.snapshot() catch return error.WitnessMismatch;
        return self.resolveSnapshot(handle, snapshot, null);
    }

    pub fn resolveForPhysicalOwner(
        self: *DetachedReclaimDirectory,
        handle: detached.DetachedTxHandle,
        physical_queue: detached.ObjectIdentity,
    ) DirectoryError!Resolved {
        const snapshot = handle.snapshot() catch return error.WitnessMismatch;
        return self.resolveSnapshot(handle, snapshot, physical_queue);
    }

    fn resolveSnapshot(
        self: *DetachedReclaimDirectory,
        handle: detached.DetachedTxHandle,
        snapshot: detached.Snapshot,
        physical_queue: ?detached.ObjectIdentity,
    ) DirectoryError!Resolved {
        const token = snapshot.metadata.packet_buf_reclaim_ticket;
        if (token == 0) return error.InvalidToken;
        self.lock();
        defer self.unlock();
        if (self.closed) return error.ClosedDirectory;
        const entry = self.entryForTokenLocked(token) orelse return error.NotBound;
        const bound_handle = entry.handle orelse return error.NotBound;
        const witness = entry.witness orelse return error.NotBound;
        if (!sameHandle(bound_handle, handle) or !sameWitness(witness, snapshot.metadata))
            return error.WitnessMismatch;
        const packet = entry.packet orelse return error.NotBound;
        if (!packetMatchesLiveWitness(packet, witness)) return error.WitnessMismatch;
        if (physical_queue) |queue| {
            if (!matchesPhysicalOwner(queue, witness)) return error.WrongPhysicalOwner;
        }
        return .{ .token = token, .packet = packet, .handle = bound_handle, .witness = witness };
    }

    /// 在池回收成功后消费此前已校验的 sidecar。
    pub fn removeAfterReclaim(
        self: *DetachedReclaimDirectory,
        resolved: Resolved,
    ) DirectoryError!void {
        self.lock();
        defer self.unlock();
        const entry = self.entryForTokenLocked(resolved.token) orelse return error.NotBound;
        const bound_handle = entry.handle orelse return error.NotBound;
        if (!sameHandle(bound_handle, resolved.handle) or entry.packet != resolved.packet)
            return error.WitnessMismatch;
        entry.* = .{};
        self.active_count -= 1;
    }

    pub fn activeCount(self: *DetachedReclaimDirectory) usize {
        self.lock();
        defer self.unlock();
        return self.active_count;
    }

    fn nextTokenLocked(self: *DetachedReclaimDirectory) DirectoryError!u64 {
        var attempts: usize = 0;
        while (attempts <= self.entries.len) : (attempts += 1) {
            self.next_token +%= 1;
            if (self.next_token == 0) self.next_token +%= 1;
            if (self.entryForTokenLocked(self.next_token) == null) return self.next_token;
        }
        return error.IdentityExhausted;
    }

    fn entryForTokenLocked(self: *DetachedReclaimDirectory, token: u64) ?*Entry {
        for (self.entries) |*entry| {
            if (entry.occupied and entry.token == token) return entry;
        }
        return null;
    }

    fn lock(self: *DetachedReclaimDirectory) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    fn unlock(self: *DetachedReclaimDirectory) void {
        self.mutex.unlock();
    }
};

fn sameHandle(a: detached.DetachedTxHandle, b: detached.DetachedTxHandle) bool {
    return a.ledger == b.ledger and a.instance_nonce == b.instance_nonce and a.key.eql(b.key);
}

fn sameWitness(a: detached.DetachedTxWitnessMetadata, b: detached.DetachedTxWitnessMetadata) bool {
    return a.source_binding.eql(b.source_binding) and
        a.app_runtime.same(b.app_runtime) and
        a.binding_capability.eql(b.binding_capability) and
        a.physical_queue.same(b.physical_queue) and
        a.buffer_identity.same(b.buffer_identity) and
        a.buffer_generation == b.buffer_generation and
        a.lease_id == b.lease_id and a.offset == b.offset and a.length == b.length and
        a.packet_buf_reclaim_ticket == b.packet_buf_reclaim_ticket and
        a.physical_owner_core == b.physical_owner_core and
        a.completion_incarnation == b.completion_incarnation;
}

fn packetMatchesStaticWitness(packet: *zlink.buffer.PacketBuf, witness: detached.DetachedTxWitnessMetadata) bool {
    // buffer_identity.slot 是描述符中的逻辑 buffer ID。它
    // 不是指针表示，绝不能与
    // 回调对象地址比较。目录的 sidecar 指针才是
    // 物理身份；这些字段是彼此独立的稳定见证。
    return witness.buffer_identity.domain == .buffer and
        witness.buffer_identity.generation != 0 and
        witness.buffer_identity.generation == witness.buffer_generation and
        witness.buffer_generation != 0 and witness.lease_id != 0 and
        witness.packet_buf_reclaim_ticket != 0 and
        (witness.physical_owner_core == std.math.maxInt(u16) or
            packet.owner_core == witness.physical_owner_core);
}

fn packetMatchesLiveWitness(packet: *zlink.buffer.PacketBuf, witness: detached.DetachedTxWitnessMetadata) bool {
    return packetMatchesStaticWitness(packet, witness) and
        packet.lease_generation == witness.buffer_generation and
        packet.lease_id == witness.lease_id;
}

fn matchesPhysicalOwner(queue: detached.ObjectIdentity, witness: detached.DetachedTxWitnessMetadata) bool {
    if (queue.domain != .physical_queue or queue.generation == 0) return false;
    if (!queue.same(witness.physical_queue)) return false;
    if (witness.physical_owner_core != std.math.maxInt(u16))
        return queue.slot == @as(u32, witness.physical_owner_core);
    return true;
}

// 本次变更有意不运行聚焦测试。
test "detached_reclaim_directory: detached reclaim directory validates token witness and physical owner" {
    var ledger = try detached.DetachedTxLedger.init(std.testing.allocator, 1);
    defer ledger.deinit() catch unreachable; // unreachable-proof: test-owned ledger init/deinit is infallible
    var directory = try DetachedReclaimDirectory.init(std.testing.allocator, 1);
    defer directory.deinit() catch unreachable; // unreachable-proof: test-owned directory init/deinit is infallible
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.owner_core = 3;
    packet.lease_generation = 7;
    packet.lease_id = 9;
    const reservation = try directory.reserve(&packet);
    const runtime = detached.AppRuntimeHandle{ .slot = 1, .generation = 2 };
    const queue = detached.ObjectIdentity{ .domain = .physical_queue, .slot = 3, .generation = 4 };
    const capability = detached.BindingCapability{ .runtime = runtime, .queue = queue, .binding_epoch = 5, .token = 6 };
    const metadata = detached.DetachedTxWitnessMetadata{
        .source_binding = .{ .app_runtime = runtime, .binding_capability = capability, .physical_queue = queue },
        .app_runtime = runtime,
        .binding_capability = capability,
        .physical_queue = queue,
        .buffer_identity = .{ .domain = .buffer, .slot = 12345, .generation = 7 },
        .buffer_generation = 7,
        .lease_id = 9,
        .offset = 0,
        .length = 0,
        .packet_buf_reclaim_ticket = reservation.token,
        .physical_owner_core = 3,
        .completion_incarnation = 10,
    };
    const handle = try ledger.reserve(metadata);
    try directory.bind(reservation, handle, metadata);
    try std.testing.expectError(error.WrongPhysicalOwner, directory.resolveForPhysicalOwner(handle, .{ .domain = .physical_queue, .slot = 2, .generation = 4 }));
    const resolved = try directory.resolveForPhysicalOwner(handle, queue);
    try directory.removeAfterReclaim(resolved);
    try ledger.abortReserved(handle);
    const receipt = try ledger.claimTerminal(handle, .abort, null);
    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);
}
