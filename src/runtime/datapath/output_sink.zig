//! 与 runtime 实现解耦的 runtime 输出契约。
const std = @import("std");
const zlink = @import("zlink");
const descriptor_dispatch = @import("../../dispatch/descriptor_dispatch.zig");
const buffer_lease = @import("../../io/buffer_lease.zig");

pub const PacketBuf = zlink.buffer.PacketBuf;

/// 仅描述符的 App 输出契约。租约在 sink 报告 `.accepted` 前
/// 仍归生产者；`.retry` 必须保留
/// 精确描述符与租约身份以便后续提交。
pub const DescriptorLeaseOutput = struct {
    descriptor: descriptor_dispatch.PacketDescriptor,
    lease: *buffer_lease.BufferLease,
    lease_id: u64,

    /// 检查进程内消费者无需解引用 App SHM 映射、
    /// 也无需声明跨进程缓冲即可验证的字段。
    pub fn valid(self: DescriptorLeaseOutput, queue_id: u32, buffer_bytes: u32) bool {
        return self.validFor(queue_id, buffer_bytes, null);
    }

    pub fn validFor(self: DescriptorLeaseOutput, queue_id: u32, buffer_bytes: u32, expected_owner: ?buffer_lease.Owner) bool {
        if (self.lease.owner == .free) return false;
        if (expected_owner) |owner| if (self.lease.owner != owner) return false;
        if (self.lease_id != self.lease.lease_id) return false;
        if (self.descriptor.lease_id != self.lease_id) return false;
        if (self.descriptor.generation != self.lease.generation) return false;
        if (self.descriptor.buffer_id != self.lease.buffer_id) return false;
        return self.descriptor.valid(queue_id, buffer_bytes);
    }

    /// 仅序列化元数据。租约指针绝不属于线上记录。
    pub fn encodeWire(self: DescriptorLeaseOutput, destination: []u8) descriptor_dispatch.WireError!void {
        return descriptor_dispatch.encodeWire(self.descriptor, destination);
    }
};

pub const DescriptorOfferResult = enum {
    accepted,
    retry,
    rejected,
};

pub const DescriptorLeaseConsumer = struct {
    ctx: ?*anyopaque = null,
    offerFn: *const fn (ctx: ?*anyopaque, output: DescriptorLeaseOutput) DescriptorOfferResult,
    reclaimFn: ?*const fn (ctx: ?*anyopaque, output: DescriptorLeaseOutput) void = null,

    pub fn offer(self: DescriptorLeaseConsumer, output: DescriptorLeaseOutput) DescriptorOfferResult {
        return self.offerFn(self.ctx, output);
    }

    pub fn reclaim(self: DescriptorLeaseConsumer, output: DescriptorLeaseOutput) void {
        if (self.reclaimFn) |reclaim_fn| reclaim_fn(self.ctx, output);
    }
};

/// 进程边界消费者契约。线上记录与校验结果
/// 不含租约指针、映射地址或归属转移操作。
pub const WireDescriptorConsumer = struct {
    ctx: ?*anyopaque = null,
    offerFn: *const fn (ctx: ?*anyopaque, wire: descriptor_dispatch.WireDescriptor, descriptor: descriptor_dispatch.PacketDescriptor, lease: buffer_lease.LeaseSnapshot) DescriptorOfferResult,

    pub fn offer(self: WireDescriptorConsumer, wire: descriptor_dispatch.WireDescriptor, descriptor: descriptor_dispatch.PacketDescriptor, lease: buffer_lease.LeaseSnapshot) DescriptorOfferResult {
        return self.offerFn(self.ctx, wire, descriptor, lease);
    }
};

/// 线上消费者边界要求显式租约查找。缺失
/// 结果即拒绝；查找实现拥有任何本地租约表。
pub const WireLeaseLookup = struct {
    ctx: ?*anyopaque = null,
    lookupFn: *const fn (ctx: ?*anyopaque, buffer_id: u32) ?buffer_lease.LeaseSnapshot,

    pub fn lookup(self: WireLeaseLookup, buffer_id: u32) ?buffer_lease.LeaseSnapshot {
        return self.lookupFn(self.ctx, buffer_id);
    }
};

const RegistryMutex = struct {
    state: std.atomic.Value(bool) = .init(false),

    fn lock(self: *RegistryMutex) void {
        while (self.state.cmpxchgWeak(false, true, .acquire, .monotonic) != null)
            std.atomic.spinLoopHint();
    }

    fn unlock(self: *RegistryMutex) void {
        self.state.store(false, .release);
    }
};

pub const DescriptorConsumerRegistry = struct {
    pub const MaxConsumers = 16;
    pub const MaxAccepted = 1024;
    pub const Token = struct {
        index: u8,
        generation: u64,
    };
    pub const RegisterError = error{RegistryFull};

    const ConsumerSlot = struct {
        consumer: DescriptorLeaseConsumer = undefined,
        wire_consumer: ?WireDescriptorConsumer = null,
        active: bool = false,
        generation: u64 = 0,
        in_flight: usize = 0,
    };
    const Accepted = struct {
        output: DescriptorLeaseOutput,
        token: Token,
    };

    lock: RegistryMutex = .{},
    consumers: [MaxConsumers]ConsumerSlot = [_]ConsumerSlot{.{}} ** MaxConsumers,
    accepted: [MaxAccepted]Accepted = undefined,
    accepted_count: usize = 0,

    pub fn register(self: *DescriptorConsumerRegistry, consumer: DescriptorLeaseConsumer) RegisterError!Token {
        self.lock.lock();
        defer self.lock.unlock();
        for (&self.consumers, 0..) |*slot, index| {
            if (slot.active) continue;
            slot.generation +%= 1;
            if (slot.generation == 0) slot.generation = 1;
            slot.consumer = consumer;
            slot.wire_consumer = null;
            slot.active = true;
            return .{ .index = @intCast(index), .generation = slot.generation };
        }
        return error.RegistryFull;
    }

    /// 为定宽线上 offer 注册仅元数据的消费者。
    /// 被接受的 offer 不会声明或转移本地 BufferLease。
    pub fn registerWire(self: *DescriptorConsumerRegistry, consumer: WireDescriptorConsumer) RegisterError!Token {
        self.lock.lock();
        defer self.lock.unlock();
        for (&self.consumers, 0..) |*slot, index| {
            if (slot.active) continue;
            slot.generation +%= 1;
            if (slot.generation == 0) slot.generation = 1;
            slot.consumer = undefined;
            slot.wire_consumer = consumer;
            slot.active = true;
            return .{ .index = @intCast(index), .generation = slot.generation };
        }
        return error.RegistryFull;
    }

    /// 停止新 offer，等待回调纪元，然后将每个
    /// 已接受租约恰好释放一次并通知消费者。
    pub fn unregister(self: *DescriptorConsumerRegistry, token: Token) bool {
        var consumer: DescriptorLeaseConsumer = undefined;
        self.lock.lock();
        if (!self.validTokenLocked(token)) {
            self.lock.unlock();
            return false;
        }
        const slot = &self.consumers[token.index];
        slot.active = false;
        while (slot.in_flight != 0) {
            self.lock.unlock();
            std.atomic.spinLoopHint();
            self.lock.lock();
        }
        consumer = slot.consumer;
        var i: usize = 0;
        while (i < self.accepted_count) {
            if (self.accepted[i].token.index != token.index or self.accepted[i].token.generation != token.generation) {
                i += 1;
                continue;
            }
            const accepted = self.accepted[i];
            self.accepted_count -= 1;
            if (i != self.accepted_count) self.accepted[i] = self.accepted[self.accepted_count];
            self.lock.unlock();
            self.reclaimAccepted(consumer, accepted.output);
            self.lock.lock();
        }
        self.lock.unlock();
        return true;
    }

    fn asConsumer(self: *DescriptorConsumerRegistry) DescriptorLeaseConsumer {
        return .{ .ctx = self, .offerFn = offerRegistry };
    }

    pub fn reclaim(self: *DescriptorConsumerRegistry, output: DescriptorLeaseOutput) bool {
        var consumer: DescriptorLeaseConsumer = undefined;
        self.lock.lock();
        var index: usize = 0;
        while (index < self.accepted_count) : (index += 1) {
            const accepted = self.accepted[index];
            if (accepted.output.lease != output.lease or accepted.output.lease_id != output.lease_id or
                !std.meta.eql(accepted.output.descriptor, output.descriptor)) continue;
            consumer = self.consumers[accepted.token.index].consumer;
            self.accepted_count -= 1;
            if (index != self.accepted_count) self.accepted[index] = self.accepted[self.accepted_count];
            self.lock.unlock();
            if (output.lease.reclaimApp(output.lease_id)) |_| {
                consumer.reclaim(output);
                return true;
            } else |_| return false;
        }
        self.lock.unlock();
        return false;
    }

    fn offer(self: *DescriptorConsumerRegistry, output: DescriptorLeaseOutput) DescriptorOfferResult {
        var consumer: DescriptorLeaseConsumer = undefined;
        var token: Token = undefined;
        self.lock.lock();
        var selected: ?usize = null;
        for (&self.consumers, 0..) |*slot, index| {
            if (slot.active) {
                selected = index;
                break;
            }
        }
        const index = selected orelse {
            self.lock.unlock();
            return .rejected;
        };
        const slot = &self.consumers[index];
        if (self.accepted_count >= MaxAccepted) {
            self.lock.unlock();
            return .retry;
        }
        slot.in_flight += 1;
        consumer = slot.consumer;
        token = .{ .index = @intCast(index), .generation = slot.generation };
        self.lock.unlock();

        const result = consumer.offer(output);
        self.lock.lock();
        slot.in_flight -= 1;
        var final_result = result;
        if (result == .accepted and self.validTokenLocked(token)) {
            self.accepted[self.accepted_count] = .{ .output = output, .token = token };
            self.accepted_count += 1;
        } else if (result == .accepted) {
            // Unregister 赢得了归属竞争。不要让 App 拥有的
            // 租约缺少注册表记录；适配器会将其回滚。
            final_result = .rejected;
        }
        self.lock.unlock();
        return final_result;
    }

    /// 依据显式提供的租约快照校验无指针线上
    /// offer，然后调用进程边界消费者。
    pub fn offerWire(self: *DescriptorConsumerRegistry, wire: descriptor_dispatch.WireDescriptor, queue_id: u32, buffer_bytes: u32, expected_owner: buffer_lease.Owner, lookup: WireLeaseLookup) DescriptorOfferResult {
        const descriptor = descriptor_dispatch.decodeWire(&wire) catch return .rejected;
        const lease = lookup.lookup(descriptor.buffer_id) orelse return .rejected;
        descriptor_dispatch.validateWire(descriptor, lease, queue_id, buffer_bytes, expected_owner) catch return .rejected;

        var consumer: WireDescriptorConsumer = undefined;
        var token: Token = undefined;
        self.lock.lock();
        var selected: ?usize = null;
        for (self.consumers, 0..) |slot, index| {
            if (slot.active and slot.wire_consumer != null) {
                selected = index;
                break;
            }
        }
        const index = selected orelse {
            self.lock.unlock();
            return .rejected;
        };
        const slot = &self.consumers[index];
        slot.in_flight += 1;
        consumer = slot.wire_consumer.?;
        token = .{ .index = @intCast(index), .generation = slot.generation };
        self.lock.unlock();

        const result = consumer.offer(wire, descriptor, lease);
        self.lock.lock();
        self.consumers[index].in_flight -= 1;
        const still_registered = self.validTokenLocked(token);
        self.lock.unlock();
        return if (still_registered) result else .rejected;
    }

    fn reclaimAccepted(self: *DescriptorConsumerRegistry, consumer: DescriptorLeaseConsumer, output: DescriptorLeaseOutput) void {
        _ = self;
        if (output.lease.reclaimApp(output.lease_id)) |_| {
            consumer.reclaim(output);
        } else |_| {}
    }

    fn validTokenLocked(self: *DescriptorConsumerRegistry, token: Token) bool {
        return self.validGenerationLocked(token) and self.consumers[token.index].active;
    }

    fn validGenerationLocked(self: *DescriptorConsumerRegistry, token: Token) bool {
        return token.index < MaxConsumers and
            self.consumers[token.index].generation == token.generation;
    }

    fn offerRegistry(ctx: ?*anyopaque, output: DescriptorLeaseOutput) DescriptorOfferResult {
        const self: *DescriptorConsumerRegistry = @ptrCast(@alignCast(ctx.?));
        return self.offer(output);
    }
};

/// 仅在运行时配置显式启用描述符输出时使用的
/// 进程内注册表。它不替代 UDS、SHM 或 eventfd。
pub var app_descriptor_consumers = DescriptorConsumerRegistry{};
var app_descriptor_output_enabled = std.atomic.Value(bool).init(false);

pub fn setAppDescriptorOutputEnabled(enabled: bool) void {
    app_descriptor_output_enabled.store(enabled, .release);
}

pub fn appDescriptorOutputAdapter(queue_id: u32, buffer_bytes: u32) DescriptorLeaseOutputAdapter {
    return .{ .queue_id = queue_id, .buffer_bytes = buffer_bytes, .registry = if (app_descriptor_output_enabled.load(.acquire)) &app_descriptor_consumers else null };
}

pub fn offerAppDescriptorOutput(output: DescriptorLeaseOutput, queue_id: u32, buffer_bytes: u32) DescriptorOfferResult {
    var adapter = appDescriptorOutputAdapter(queue_id, buffer_bytes);
    return adapter.offer(output);
}

pub fn reclaimAppDescriptorOutput(output: DescriptorLeaseOutput, queue_id: u32, buffer_bytes: u32) bool {
    var adapter = appDescriptorOutputAdapter(queue_id, buffer_bytes);
    return adapter.reclaim(output);
}

pub const DescriptorLeaseOutputSink = struct {
    ctx: ?*anyopaque,
    offerFn: *const fn (ctx: ?*anyopaque, output: DescriptorLeaseOutput) DescriptorOfferResult,

    pub fn offer(self: DescriptorLeaseOutputSink, output: DescriptorLeaseOutput) DescriptorOfferResult {
        return self.offerFn(self.ctx, output);
    }
};

pub const DescriptorLeaseOutputAdapter = struct {
    /// 适配器有意保持进程内。消费者必须要么
    /// 接受租约，要么在保留精确输出的同时请求重试，要么
    /// 在不假定归属的情况下拒绝。不得将此契约
    /// 视为跨进程 UMEM 或描述符移交。
    ctx: ?*anyopaque = null,
    queue_id: u32,
    buffer_bytes: u32,
    consumer: ?DescriptorLeaseConsumer = null,
    registry: ?*DescriptorConsumerRegistry = null,

    pub fn sink(self: *DescriptorLeaseOutputAdapter) DescriptorLeaseOutputSink {
        return .{ .ctx = self, .offerFn = offerAdapter };
    }

    pub fn offer(self: *DescriptorLeaseOutputAdapter, output: DescriptorLeaseOutput) DescriptorOfferResult {
        if (!output.validFor(self.queue_id, self.buffer_bytes, .protocol)) return .rejected;
        const consumer = self.consumer orelse if (self.registry) |registry| registry.asConsumer() else return .rejected;
        output.lease.claimApp(output.lease_id) catch return .rejected;
        const result = consumer.offer(output);
        switch (result) {
            .accepted => return .accepted,
            .retry, .rejected => {
                output.lease.returnAppToProtocol(output.lease_id) catch return .rejected;
                return result;
            },
        }
    }

    /// 在消费者关闭期间回收此前已接受的输出。
    /// 适配器执行唯一的 .app -> .free 转换，然后通知
    /// 注入的消费者；回调不得再次释放租约。
    pub fn reclaim(self: *DescriptorLeaseOutputAdapter, output: DescriptorLeaseOutput) bool {
        if (!output.validFor(self.queue_id, self.buffer_bytes, .app)) return false;
        if (self.registry) |registry| return registry.reclaim(output);
        output.lease.reclaimApp(output.lease_id) catch return false;
        if (self.consumer) |consumer| consumer.reclaim(output);
        return true;
    }

    fn offerAdapter(ctx: ?*anyopaque, output: DescriptorLeaseOutput) DescriptorOfferResult {
        const self: *DescriptorLeaseOutputAdapter = @ptrCast(@alignCast(ctx.?));
        return self.offer(output);
    }
};

pub const CompletionSink = struct {
    ctx: ?*anyopaque,
    flushShardFn: *const fn (ctx: ?*anyopaque, shard_idx: u16) void,

    pub fn flushShard(self: CompletionSink, shard_idx: u16) void {
        self.flushShardFn(self.ctx, shard_idx);
    }
};

pub const TxOutputSink = struct {
    ctx: ?*anyopaque,
    sendFn: *const fn (ctx: ?*anyopaque, queue_id: u32, packets: []const *PacketBuf) usize,
    kickFn: ?*const fn (ctx: ?*anyopaque, queue_id: u32) void = null,

    pub fn send(self: TxOutputSink, queue_id: u32, packets: []const *PacketBuf) usize {
        return self.sendFn(self.ctx, queue_id, packets);
    }

    pub fn kick(self: TxOutputSink, queue_id: u32) void {
        if (self.kickFn) |kick_fn| kick_fn(self.ctx, queue_id);
    }
};
