//! 压力感知与队列负载均衡能力（runtime_pressure）
//! 从 runtime.zig 拆分：PressureAwareCapability 定义及其查询与压力刷新逻辑。
const std = @import("std");
const runtime_registry_mod = @import("runtime_registry.zig");
const tx_helpers = @import("runtime_tx.zig");
const StackRuntime = @import("runtime.zig").StackRuntime;
const swallowed = @import("../../common/swallowed.zig");

pub const PressureAwareCapability = struct {
    configured: bool = false,
    production_enabled: bool = false,
    registry_healthy: bool = false,
    runtime_contexts_ready: bool = false,
    app_runtime_ios_ready: bool = false,
    health_window_ready: bool = false,
    health_window_ms: u32 = 0,
    reason: runtime_registry_mod.PressureAwareReason = .disabled_by_config,

    pub fn enabled(self: PressureAwareCapability) bool {
        return self.production_enabled and self.configured and self.registry_healthy and
            self.runtime_contexts_ready and self.app_runtime_ios_ready and self.health_window_ready;
    }

    pub fn reasonName(self: PressureAwareCapability) []const u8 {
        return @tagName(self.reason);
    }
};

pub fn setPressureAwareProductionEnabled(self: *StackRuntime, enabled: bool) void {
    self.config.pressure_aware_production_enable = enabled;
}

pub fn pressureAwareEnabled(self: *StackRuntime) bool {
    return self.pressureAwareCapability().enabled();
}

pub fn pressureAwareCapability(self: *StackRuntime) PressureAwareCapability {
    var result = PressureAwareCapability{
        .configured = self.config.pressure_aware_rebalance,
        .production_enabled = self.config.pressure_aware_production_enable,
        .health_window_ms = self.config.pressure_aware_health_window_ms,
    };
    if (!result.production_enabled) {
        result.reason = .production_disabled;
        return result;
    }
    if (!result.configured) return result;
    const registry_health = self.runtime_registry.pressureAwareHealth();
    result.registry_healthy = registry_health.healthy;
    if (!result.registry_healthy) {
        result.reason = registry_health.reason;
        return result;
    }

    const health = self.runtime_registry.pressureAwareHealthAt(
        tx_helpers.monotonicNowNs(),
        @as(u64, self.config.pressure_aware_health_window_ms) * std.time.ns_per_ms,
    );
    result.health_window_ready = health.healthy;
    if (!health.healthy) {
        result.reason = health.reason;
        return result;
    }

    result.runtime_contexts_ready = true;
    result.app_runtime_ios_ready = true;
    for (self.runtime_registry.entries[0..self.runtime_registry.count]) |slot| {
        const entry = slot.entry;
        const queue_id = entry.queue_id orelse {
            continue;
        };
        const shard = self.shardForQueue(queue_id) orelse {
            result.runtime_contexts_ready = false;
            result.app_runtime_ios_ready = false;
            result.reason = .runtime_context_unready;
            break;
        };
        const queue_runtime = shard.queue_runtime orelse {
            result.app_runtime_ios_ready = false;
            result.reason = .app_runtime_io_unready;
            break;
        };
        if (shard.protocolEngine() == null or shard.runtime_context.generation != entry.generation or
            !shard.runtime_context.isReady() or shard.runtime_context.descriptorLane() == null or
            !queue_runtime.isLive() or queue_runtime.ownerId() == 0)
        {
            result.runtime_contexts_ready = false;
            result.reason = .runtime_context_unready;
        }
        if (shard.runtime_context.rxDepth() > @import("runtime_context.zig").RuntimeContext.RX_MAILBOX_CAPACITY) {
            result.app_runtime_ios_ready = false;
            result.reason = .app_runtime_io_unready;
        }
    }
    return result;
}

/// 将队列本地压力发布到 Runtime Registry。
pub fn refreshRuntimePressure(self: *StackRuntime) void {
    for (self.shards) |*shard| {
        const ingress_depth: usize = if (shard.queue_runtime) |queue_runtime|
            queue_runtime.ingress.depth()
        else
            0;
        const tx_depth = shard.runtime_context.txDepth();
        const pressure = @min(@as(usize, std.math.maxInt(u32)), ingress_depth + tx_depth);
        self.runtime_registry.setPressure(@intCast(shard.queue_id), @intCast(pressure)) catch {
            swallowed.note(.runtime_best_effort);
        };
    }
}
