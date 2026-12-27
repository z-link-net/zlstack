//! AppRuntime 所持对象的不透明 ABI 令牌。
//!
//! 物理 QueueLocal 句柄仍由 zlstack-abi.Handle 编码。AppRuntime 对象使用
//! 此表，因为一个 uint64 物理句柄无法承载 AppRuntime 完整的
//! (slot, generation) 身份。
const std = @import("std");
const zabi = @import("zlstack_abi");
const identity = @import("../core/object_identity.zig");

pub const AppRuntimeHandle = identity.AppRuntimeHandle;
pub const ObjectType = zabi.Type;

pub const Binding = struct {
    token: u64,
    runtime: AppRuntimeHandle,
    object_type: ObjectType,
    /// 该本地对象的属主 AppShard 索引。缺少它会令
    /// 每分片会话/连接槽（在每个分片上重复）绑定到
    /// 同一不透明令牌，ABI 无法区分分片本地 ID。
    shard_index: u16,
    local_id: u64,
};

const ObjectKey = struct {
    runtime: AppRuntimeHandle,
    object_type: ObjectType,
    shard_index: u16,
    local_id: u64,
};

pub const HandleSlot = struct {
    generation: u32 = 0,
    used: bool = false,
    /// 无锁 resolve 的 seqlock 版本（写者持全局锁、写前奇数写后偶数）。
    /// 读路径不取锁：拷贝 binding 前后校验 seq 一致，避免 AppShard worker
    /// 在全局表锁上的高频自旋（profile 中 opaqueObject/decodeConn 60%+ 自旋）。
    seq: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    binding: Binding = undefined,
};

/// 通过 volatile 逐字段写 Binding，避免 seqlock 读者观测到撕裂路径
/// （写者由 slot.seq 奇偶包夹，读侧最终以 seq 一致性判定重试）。
fn writeBindingVolatile(p: *Binding, binding: Binding) void {
    @as(*volatile u64, &p.token).* = binding.token;
    @as(*volatile u32, &p.runtime.slot).* = binding.runtime.slot;
    @as(*volatile u64, &p.runtime.generation).* = binding.runtime.generation;
    @as(*volatile zabi.Type, &p.object_type).* = binding.object_type;
    @as(*volatile u16, &p.shard_index).* = binding.shard_index;
    @as(*volatile u64, &p.local_id).* = binding.local_id;
}

fn readBindingVolatile(p: *const Binding) Binding {
    return .{
        .token = @as(*const volatile u64, &p.token).*,
        .runtime = .{
            .slot = @as(*const volatile u32, &p.runtime.slot).*,
            .generation = @as(*const volatile u64, &p.runtime.generation).*,
        },
        .object_type = @as(*const volatile zabi.Type, &p.object_type).*,
        .shard_index = @as(*const volatile u16, &p.shard_index).*,
        .local_id = @as(*const volatile u64, &p.local_id).*,
    };
}

fn beginSlotWrite(slot: *HandleSlot) u32 {
    const prev = slot.seq.load(.monotonic);
    slot.seq.store(prev | 1, .seq_cst);
    return prev;
}

fn endSlotWrite(slot: *HandleSlot, prev: u32) void {
    slot.seq.store(prev +% 2, .release);
}

pub const OpaqueHandleTable = struct {
    pub const PREFIX: u64 = 0xFFFF_0000_0000_0000;
    const TOKEN_MASK: u64 = 0x0000_FFFF_FFFF_FFFF;
    pub const MAX_OPAQUE_SLOTS: usize = 131072;
    const INDEX_MASK: u64 = 0x0001_FFFF; // 17 位：0..131071
    const GEN_SHIFT: u6 = 17;
    const GEN_MASK: u64 = 0x7FFF_FFFF; // 31 位

    allocator: std.mem.Allocator,
    slots: []HandleSlot,
    free_bitmap: []u64,
    alloc_cursor: usize = 0,
    objects: std.AutoHashMap(ObjectKey, u64),
    issued_tokens: std.AutoHashMap(u64, void),
    lock: std.atomic.Mutex = .unlocked,

    pub fn init(allocator: std.mem.Allocator) OpaqueHandleTable {
        // panic-proof: 进程级句柄表没有错误通道，缺少槽位则无法工作。
        const slots = allocator.alloc(HandleSlot, MAX_OPAQUE_SLOTS) catch @panic("OpaqueHandleTable OOM");
        @memset(slots, .{ .generation = 0, .used = false, .binding = undefined });
        // panic-proof: 位图必须与槽位一并存在；部分初始化不可用。
        const bitmap = allocator.alloc(u64, MAX_OPAQUE_SLOTS / 64) catch @panic("OpaqueHandleTable OOM");
        @memset(bitmap, ~@as(u64, 0));
        return .{
            .allocator = allocator,
            .slots = slots,
            .free_bitmap = bitmap,
            .objects = std.AutoHashMap(ObjectKey, u64).init(allocator),
            .issued_tokens = std.AutoHashMap(u64, void).init(allocator),
        };
    }

    pub fn deinit(self: *OpaqueHandleTable) void {
        self.allocator.free(self.slots);
        self.allocator.free(self.free_bitmap);
        self.objects.deinit();
        self.issued_tokens.deinit();
        self.* = undefined;
    }

    pub fn isOpaque(token: u64) bool {
        return token & ~TOKEN_MASK == PREFIX;
    }

    /// 返回某个 AppRuntime 对象的稳定不透明令牌。
    pub fn bind(self: *OpaqueHandleTable, runtime: AppRuntimeHandle, object_type: ObjectType, shard_index: u16, local_id: u64) !u64 {
        if (runtime.generation == 0) return error.InvalidGeneration;
        self.lockTable();
        defer self.unlockTable();

        const key = ObjectKey{ .runtime = runtime, .object_type = object_type, .shard_index = shard_index, .local_id = local_id };
        if (self.objects.get(key)) |existing| return existing;

        var allocated_idx: ?usize = null;
        const total_words = self.free_bitmap.len;
        const mask = total_words - 1;
        const is_pow2 = (total_words & mask) == 0 and total_words > 0;
        var scanned_words: usize = 0;
        var w_idx = if (is_pow2) self.alloc_cursor & mask else self.alloc_cursor % total_words;
        while (scanned_words < total_words) : (scanned_words += 1) {
            const word = self.free_bitmap[w_idx];
            if (word != 0) {
                const bit = @ctz(word);
                const idx = (w_idx << 6) | bit;
                if (idx < self.slots.len) {
                    self.free_bitmap[w_idx] &= ~(@as(u64, 1) << @intCast(bit));
                    // 同一 word 仍有余位时留在当前 word，避免每次只分配 bit0
                    //（低 6 位恒为 0 会让 opaque token 的 TLS shard 哈希全部碰撞）。
                    self.alloc_cursor = if (self.free_bitmap[w_idx] != 0)
                        w_idx
                    else if (is_pow2)
                        (w_idx + 1) & mask
                    else
                        (w_idx + 1) % total_words;
                    allocated_idx = idx;
                    break;
                }
            }
            w_idx = if (is_pow2) (w_idx + 1) & mask else (w_idx + 1) % total_words;
        }
        const idx = allocated_idx orelse return error.TableFull;
        const slot = &self.slots[idx];
        var new_gen = (slot.generation + 1) & @as(u32, @intCast(GEN_MASK));
        if (new_gen == 0) new_gen = 1;

        const token = PREFIX | (@as(u64, new_gen) << GEN_SHIFT) | @as(u64, idx);
        const wseq = beginSlotWrite(slot);
        writeBindingVolatile(&slot.binding, Binding{
            .token = token,
            .runtime = runtime,
            .object_type = object_type,
            .shard_index = shard_index,
            .local_id = local_id,
        });
        @atomicStore(u32, &slot.generation, new_gen, .release);
        @atomicStore(bool, &slot.used, true, .release);
        endSlotWrite(slot, wseq);

        errdefer {
            const eseq = beginSlotWrite(slot);
            @atomicStore(bool, &slot.used, false, .release);
            endSlotWrite(slot, eseq);
            const word_idx = idx >> 6;
            const bit = idx & 63;
            self.free_bitmap[word_idx] |= (@as(u64, 1) << @intCast(bit));
        }

        try self.objects.put(key, token);
        errdefer _ = self.objects.remove(key);
        try self.issued_tokens.put(token, {});
        return token;
    }

    pub fn wasIssued(self: *OpaqueHandleTable, token: u64) bool {
        if (!isOpaque(token)) return false;
        self.lockTable();
        defer self.unlockTable();
        return self.issued_tokens.contains(token);
    }

    /// 在与变更和复用相同的锁下复制完整 binding。
    /// 仅凭原子标志无法保护非原子的 Binding 字段免受写入方影响。
    pub fn resolve(self: *OpaqueHandleTable, token: u64) ?Binding {
        if (!isOpaque(token)) return null;
        const index = @as(usize, @intCast(token & INDEX_MASK));
        if (index >= self.slots.len) return null;
        const slot = &self.slots[index];
        const gen = @as(u32, @intCast((token >> GEN_SHIFT) & GEN_MASK));
        var spins: u32 = 0;
        while (spins < 64) : (spins += 1) {
            const s1 = slot.seq.load(.acquire);
            if ((s1 & 1) != 0) {
                std.atomic.spinLoopHint();
                continue;
            }
            if (!@atomicLoad(bool, &slot.used, .acquire)) return null;
            if (@atomicLoad(u32, &slot.generation, .acquire) != gen) return null;
            const b = readBindingVolatile(&slot.binding);
            const s2 = slot.seq.load(.acquire);
            if (s1 == s2) return b;
            std.atomic.spinLoopHint();
        }
        // 病态写者churn 回退到全局锁，与写者互斥（写者持 lockTable）。
        self.lockTable();
        defer self.unlockTable();
        if (!@atomicLoad(bool, &slot.used, .acquire)) return null;
        if (@atomicLoad(u32, &slot.generation, .acquire) != gen) return null;
        return readBindingVolatile(&slot.binding);
    }

    pub fn resolveForRuntime(
        self: *OpaqueHandleTable,
        token: u64,
        runtime: AppRuntimeHandle,
        object_type: ObjectType,
        shard_index: u16,
    ) !u64 {
        const binding = self.resolve(token) orelse return error.InvalidHandle;
        if (binding.object_type != object_type) return error.WrongType;
        if (!binding.runtime.same(runtime)) return error.StaleGeneration;
        if (binding.shard_index != shard_index) return error.WrongDomain;
        return binding.local_id;
    }

    pub fn unbindObject(self: *OpaqueHandleTable, runtime: AppRuntimeHandle, object_type: ObjectType, shard_index: u16, local_id: u64) void {
        self.lockTable();
        defer self.unlockTable();
        const key = ObjectKey{ .runtime = runtime, .object_type = object_type, .shard_index = shard_index, .local_id = local_id };
        if (self.objects.fetchRemove(key)) |entry| {
            const token = entry.value;
            const idx = @as(usize, @intCast(token & INDEX_MASK));
            if (idx < self.slots.len) {
                const slot = &self.slots[idx];
                const wseq = beginSlotWrite(slot);
                @atomicStore(bool, &slot.used, false, .release);
                var next_gen = (slot.generation + 1) & @as(u32, @intCast(GEN_MASK));
                if (next_gen == 0) next_gen = 1;
                @atomicStore(u32, &slot.generation, next_gen, .release);
                endSlotWrite(slot, wseq);
                const word_idx = idx >> 6;
                const bit = idx & 63;
                self.free_bitmap[word_idx] |= (@as(u64, 1) << @intCast(bit));
            }
        }
    }

    /// 移除某 runtime 身份的所有对象绑定。同一槽位后续代次
    /// 无法观测到这些条目。
    pub fn unbindRuntime(self: *OpaqueHandleTable, runtime: AppRuntimeHandle) void {
        _ = self.unbindRuntimeScan(runtime);
    }

    fn unbindRuntimeScan(self: *OpaqueHandleTable, runtime: AppRuntimeHandle) usize {
        self.lockTable();
        defer self.unlockTable();
        // 单次遍历固定槽位。在迭代哈希桶期间从哈希表移除会使迭代器失效；
        // 槽位数组则是稳定的。
        var visits: usize = 0;
        for (self.slots, 0..) |*slot, idx| {
            visits += 1;
            if (!slot.used or !slot.binding.runtime.same(runtime)) continue;
            const binding = slot.binding;
            _ = self.objects.remove(.{
                .runtime = binding.runtime,
                .object_type = binding.object_type,
                .shard_index = binding.shard_index,
                .local_id = binding.local_id,
            });
            const wseq = beginSlotWrite(slot);
            @atomicStore(bool, &slot.used, false, .release);
            var next_gen = (slot.generation + 1) & @as(u32, @intCast(GEN_MASK));
            if (next_gen == 0) next_gen = 1;
            @atomicStore(u32, &slot.generation, next_gen, .release);
            endSlotWrite(slot, wseq);
            self.free_bitmap[idx >> 6] |= (@as(u64, 1) << @intCast(idx & 63));
        }
        return visits;
    }

    fn lockTable(self: *OpaqueHandleTable) void {
        while (!self.lock.tryLock()) std.atomic.spinLoopHint();
    }

    fn unlockTable(self: *OpaqueHandleTable) void {
        self.lock.unlock();
    }
};

var global_table: ?OpaqueHandleTable = null;
var global_table_ptr: ?*OpaqueHandleTable = null;
var global_table_lock: std.atomic.Mutex = .unlocked;

/// 返回进程级不透明注册表。初始化已同步，
/// 使首批并发 ABI 调用无法发布或观测到
/// 部分初始化的表。快路径通过原子加载完全无锁。
pub inline fn global() *OpaqueHandleTable {
    if (@atomicLoad(?*OpaqueHandleTable, &global_table_ptr, .acquire)) |tbl| {
        return tbl;
    }
    return globalSlow();
}

fn globalSlow() *OpaqueHandleTable {
    while (!global_table_lock.tryLock()) std.atomic.spinLoopHint();
    defer global_table_lock.unlock();
    if (global_table_ptr == null) {
        global_table = OpaqueHandleTable.init(std.heap.c_allocator);
        @atomicStore(?*OpaqueHandleTable, &global_table_ptr, &global_table.?, .release);
    }
    return global_table_ptr.?;
}

pub inline fn resolve(token: u64) ?Binding {
    return global().resolve(token);
}

test "app_handle: opaque global registry initialization is synchronized" {
    const Probe = struct {
        fn run(out: *?*OpaqueHandleTable) void {
            out.* = global();
        }
    };

    var pointers: [8]?*OpaqueHandleTable = .{null} ** 8;
    var threads: [8]std.Thread = undefined;
    for (&pointers, 0..) |*pointer, index| {
        threads[index] = try std.Thread.spawn(.{}, Probe.run, .{pointer});
    }
    for (&threads) |*thread| thread.join();

    const first = pointers[0].?;
    for (pointers[1..]) |pointer| try std.testing.expectEqual(first, pointer.?);
}

test "app_handle: opaque token allocation spreads low slot bits across words" {
    var table = OpaqueHandleTable.init(std.testing.allocator);
    defer table.deinit();
    const runtime = try AppRuntimeHandle.init(0x8000, 1);
    var low_bits_seen: u64 = 0;
    for (0..64) |i| {
        const token = try table.bind(runtime, .conn, 0, i);
        low_bits_seen |= @as(u64, 1) << @intCast(token & 63);
    }
    try std.testing.expectEqual(~@as(u64, 0), low_bits_seen);
}

test "app_handle: opaque app handle preserves full wide runtime identity" {
    var table = OpaqueHandleTable.init(std.testing.allocator);
    defer table.deinit();
    const runtime = try AppRuntimeHandle.init(0x8000, 0x1_0000_0001);
    const token = try table.bind(runtime, .listener, 0, 7);
    try std.testing.expect(OpaqueHandleTable.isOpaque(token));
    const binding = table.resolve(token).?;
    try std.testing.expectEqual(runtime, binding.runtime);
    try std.testing.expectEqual(@as(u64, 7), try table.resolveForRuntime(token, runtime, .listener, 0));
}

test "app_handle: opaque app handle isolates shard-local object slots" {
    var table = OpaqueHandleTable.init(std.testing.allocator);
    defer table.deinit();
    const runtime = try AppRuntimeHandle.init(0x8000, 1);
    const shard0 = try table.bind(runtime, .conn, 0, 5);
    const shard1 = try table.bind(runtime, .conn, 1, 5);
    try std.testing.expect(shard0 != shard1);
    try std.testing.expectEqual(@as(u64, 5), try table.resolveForRuntime(shard0, runtime, .conn, 0));
    try std.testing.expectEqual(@as(u64, 5), try table.resolveForRuntime(shard1, runtime, .conn, 1));
    try std.testing.expectError(error.WrongDomain, table.resolveForRuntime(shard1, runtime, .conn, 0));
    table.unbindObject(runtime, .conn, 1, 5);
    try std.testing.expect(table.resolve(shard1) == null);
    try std.testing.expect(table.resolve(shard0) != null);
}

test "app_handle: opaque app handle rejects stale slot reuse" {
    var table = OpaqueHandleTable.init(std.testing.allocator);
    defer table.deinit();
    const first = try AppRuntimeHandle.init(0x8000, 1);
    const second = try AppRuntimeHandle.init(0x8000, 2);
    const token = try table.bind(first, .conn, 0, 3);
    try std.testing.expectError(error.StaleGeneration, table.resolveForRuntime(token, second, .conn, 0));
    table.unbindRuntime(first);
    try std.testing.expect(table.resolve(token) == null);
}

test "app_handle: opaque app handle reuses object token only for exact identity" {
    var table = OpaqueHandleTable.init(std.testing.allocator);
    defer table.deinit();
    const first = try AppRuntimeHandle.init(0x8001, 9);
    const same = try table.bind(first, .listener, 0, 4);
    try std.testing.expectEqual(same, try table.bind(first, .listener, 0, 4));
    const different = try table.bind(first, .listener, 0, 5);
    try std.testing.expect(different != same);
}

test "app_handle: opaque concurrent resolve never observes a reused mixed binding" {
    const Probe = struct {
        fn mutate(table: *OpaqueHandleTable, runtime: AppRuntimeHandle, stop: *std.atomic.Value(bool), failed: *std.atomic.Value(bool), published: *std.atomic.Value(u64)) void {
            var i: u64 = 0;
            while (i < 10000) : (i += 1) {
                const token = table.bind(runtime, .conn, @intCast(i % 2), i) catch {
                    failed.store(true, .release);
                    break;
                };
                published.store(token, .release);
                const binding = table.resolve(token) orelse {
                    failed.store(true, .release);
                    break;
                };
                if (binding.token != token or !binding.runtime.same(runtime) or binding.local_id != i or binding.shard_index != i % 2)
                    failed.store(true, .release);
                table.unbindObject(runtime, .conn, @intCast(i % 2), i);
                // 强制立即复用，而不是轮转 131072 个槽位。
                table.alloc_cursor = 0;
            }
            stop.store(true, .release);
        }
    };
    var table = OpaqueHandleTable.init(std.testing.allocator);
    defer table.deinit();
    const first = try AppRuntimeHandle.init(0x8000, 11);
    const second = try AppRuntimeHandle.init(0x8001, 22);
    const stable = try table.bind(first, .listener, 3, 99);
    var stop = std.atomic.Value(bool).init(false);
    var failed = std.atomic.Value(bool).init(false);
    var published = std.atomic.Value(u64).init(0);
    const writer = try std.Thread.spawn(.{}, Probe.mutate, .{ &table, second, &stop, &failed, &published });
    while (!stop.load(.acquire)) {
        const observed = published.load(.acquire);
        if (table.resolve(observed)) |concurrent| {
            if (concurrent.token != observed or !concurrent.runtime.same(second) or concurrent.object_type != .conn or concurrent.shard_index != concurrent.local_id % 2)
                failed.store(true, .release);
        }
        const binding = table.resolve(stable).?;
        if (!binding.runtime.same(first) or binding.object_type != .listener or binding.shard_index != 3 or binding.local_id != 99)
            failed.store(true, .release);
    }
    writer.join();
    try std.testing.expect(!failed.load(.acquire));
    for (0..128) |index| _ = try table.bind(second, .conn, @intCast(index % 2), index + 100000);
    try std.testing.expectEqual(@as(u32, 129), table.objects.count());
    try std.testing.expectEqual(table.slots.len, table.unbindRuntimeScan(second));
    try std.testing.expectEqual(@as(u32, 1), table.objects.count());
    try std.testing.expect(table.resolve(stable) != null);
    table.unbindRuntime(first);
    try std.testing.expect(table.resolve(stable) == null);
    try std.testing.expectEqual(@as(u32, 0), table.objects.count());
    try std.testing.expect(table.wasIssued(stable));
}

test "app_handle: opaque binding snapshot survives barrier-controlled slot reuse" {
    const Probe = struct {
        table: *OpaqueHandleTable,
        token: u64,
        stage: std.atomic.Value(u32) = .init(0),
        snapshot: ?Binding = null,
        stale_after_reuse: ?Binding = null,

        fn read(self: *@This()) void {
            self.snapshot = self.table.resolve(self.token);
            self.stage.store(1, .release);
            while (self.stage.load(.acquire) != 2) std.atomic.spinLoopHint();
            self.stale_after_reuse = self.table.resolve(self.token);
        }
    };
    var table = OpaqueHandleTable.init(std.testing.allocator);
    defer table.deinit();
    const first = try AppRuntimeHandle.init(0x8000, 101);
    const second = try AppRuntimeHandle.init(0x8001, 202);
    const token = try table.bind(first, .listener, 3, 303);
    var probe = Probe{ .table = &table, .token = token };
    const reader = try std.Thread.spawn(.{}, Probe.read, .{&probe});
    while (probe.stage.load(.acquire) != 1) std.atomic.spinLoopHint();
    table.unbindRuntime(first);
    table.alloc_cursor = 0;
    // 即使在分配失败时也要释放等待中的读者。
    const replacement_result = table.bind(second, .conn, 4, 404);
    probe.stage.store(2, .release);
    reader.join();
    const replacement = try replacement_result;
    try std.testing.expectEqual(token & OpaqueHandleTable.INDEX_MASK, replacement & OpaqueHandleTable.INDEX_MASK);
    try std.testing.expectEqual(Binding{
        .token = token,
        .runtime = first,
        .object_type = .listener,
        .shard_index = 3,
        .local_id = 303,
    }, probe.snapshot.?);
    try std.testing.expect(probe.stale_after_reuse == null);
    try std.testing.expectEqual(Binding{
        .token = replacement,
        .runtime = second,
        .object_type = .conn,
        .shard_index = 4,
        .local_id = 404,
    }, table.resolve(replacement).?);
}
