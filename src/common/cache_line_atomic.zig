//! 按 cache line 对齐的原子值包装。
//!
//! 用于 per-shard / per-worker 的共享原子标志数组：若多个 shard 的 owner
//! 线程各自写不同下标但落在同一 64B cache line（例如 `[MAX_SHARDS]atomic.Value(bool)`
//! 仅占 16B），每次 `xchg`/`store` 都会导致整行在核间 ping-pong（伪共享）。
//! 结构体字段 align(64) 使每个元素独占一行，API 与 std.atomic.Value(T) 保持一致，
//! 调用点无需改动。
const std = @import("std");

const AtomicOrder = std.builtin.AtomicOrder;

pub const CACHE_LINE_SIZE: usize = 64;

pub fn PaddedAtomic(comptime T: type, comptime default_value: T) type {
    return struct {
        const Self = @This();
        const Inner = std.atomic.Value(T);

        inner: Inner align(CACHE_LINE_SIZE) = Inner.init(default_value),

        comptime {
            if (@sizeOf(Self) < CACHE_LINE_SIZE) {
                @compileError("PaddedAtomic must occupy at least one cache line");
            }
        }

        pub inline fn load(self: *const Self, comptime order: AtomicOrder) T {
            return self.inner.load(order);
        }
        pub inline fn store(self: *Self, value: T, comptime order: AtomicOrder) void {
            self.inner.store(value, order);
        }
        pub inline fn swap(self: *Self, operand: T, comptime order: AtomicOrder) T {
            return self.inner.swap(operand, order);
        }
        pub inline fn cmpxchgWeak(
            self: *Self,
            expected_value: T,
            new_value: T,
            comptime success_order: AtomicOrder,
            comptime fail_order: AtomicOrder,
        ) ?T {
            return self.inner.cmpxchgWeak(expected_value, new_value, success_order, fail_order);
        }
        pub inline fn cmpxchgStrong(
            self: *Self,
            expected_value: T,
            new_value: T,
            comptime success_order: AtomicOrder,
            comptime fail_order: AtomicOrder,
        ) ?T {
            return self.inner.cmpxchgStrong(expected_value, new_value, success_order, fail_order);
        }
        pub inline fn fetchAdd(self: *Self, operand: T, comptime order: AtomicOrder) T {
            return self.inner.fetchAdd(operand, order);
        }
        pub inline fn fetchSub(self: *Self, operand: T, comptime order: AtomicOrder) T {
            return self.inner.fetchSub(operand, order);
        }
        pub inline fn fetchAnd(self: *Self, operand: T, comptime order: AtomicOrder) T {
            return self.inner.fetchAnd(operand, order);
        }
        pub inline fn fetchOr(self: *Self, operand: T, comptime order: AtomicOrder) T {
            return self.inner.fetchOr(operand, order);
        }
        pub inline fn fetchXor(self: *Self, operand: T, comptime order: AtomicOrder) T {
            return self.inner.fetchXor(operand, order);
        }
    };
}
