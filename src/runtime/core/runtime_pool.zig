//! Runtime 拥有的协议上下文池。
//! AppRuntimeWorker 从该池借用上下文，但不拥有它。
const std = @import("std");
const context_mod = @import("runtime_context.zig");

pub const RuntimePool = struct {
    allocator: std.mem.Allocator,
    contexts: []context_mod.RuntimeContext,

    pub fn init(allocator: std.mem.Allocator, count: usize) !RuntimePool {
        if (count == 0) return error.InvalidCapacity;
        const contexts = try allocator.alloc(context_mod.RuntimeContext, count);
        var initialized: usize = 0;
        errdefer {
            while (initialized > 0) {
                initialized -= 1;
                contexts[initialized].deinit();
            }
            allocator.free(contexts);
        }
        for (contexts, 0..) |*context, index| {
            context.* = try context_mod.RuntimeContext.init(allocator, @as(u16, @intCast(index)));
            initialized += 1;
        }
        return .{ .allocator = allocator, .contexts = contexts };
    }

    pub fn deinit(self: *RuntimePool) void {
        for (self.contexts) |*context| context.deinit();
        self.allocator.free(self.contexts);
        self.* = undefined;
    }

    pub fn get(self: *RuntimePool, runtime_id: usize) ?*context_mod.RuntimeContext {
        if (runtime_id >= self.contexts.len) return null;
        return &self.contexts[runtime_id];
    }

    pub fn getByRuntimeId(self: *RuntimePool, runtime_id: u16) ?*context_mod.RuntimeContext {
        for (self.contexts) |*context| {
            if (context.runtime_id == runtime_id) return context;
        }
        return null;
    }

    pub fn recover(self: *RuntimePool, runtime_id: usize) !*context_mod.RuntimeContext {
        const context = self.get(runtime_id) orelse return error.InvalidRuntime;
        try context.recover();
        return context;
    }
};

test "runtime_pool: runtime pool isolates context lifecycle" {
    var pool = try RuntimePool.init(std.testing.allocator, 2);
    defer pool.deinit();
    try std.testing.expect(pool.get(0).? != pool.get(1).?);
    try std.testing.expectEqual(@as(u16, 0), pool.get(0).?.runtime_id);
    try std.testing.expectEqual(@as(u16, 1), pool.get(1).?.runtime_id);
}
