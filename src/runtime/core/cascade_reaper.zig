//! cascade_reaper.zig - App 异常崩溃感知与跨进程 SHM 资源级联清收安全网引擎
//!
//! 负责在客户端业务进程发生异常（SIGSEGV, kill -9, OOM-Killer）或正常退出时，
//! 执行毫秒级资源级联强制回收：
//! 1. 强制归还未还的大页 PacketBuf / SHM 租约与重试队列槽位；
//! 2. 对所属活连接向对端发送 TCP RST（崩溃模式）或优雅 FIN（正常模式）；
//! 3. 彻底释放该 App 独占的 SHM 映射与 Eventfd；
//! 4. 统计清收指标并记录生产级审计日志。

const std = @import("std");
const zabi = @import("zlstack_abi");
const os_compat = @import("../../common/os_compat.zig");
const zig_api = @import("../../abi/zig_api.zig");
const App = @import("../../ipc/uds/app.zig").App;
const app_handle = @import("../app/app_handle.zig");

pub const ReclamationStats = struct {
    app_id: u32 = 0,
    pid: i32 = 0,
    is_crash: bool = false,
    reclaimed_connections: u32 = 0,
    failed_connections: u32 = 0,
    reclaimed_leases: u32 = 0,
    reclaimed_rx_buffers: u32 = 0,
    reclaimed_tx_buffers: u32 = 0,
    duration_us: u64 = 0,
};

const log = @import("../../common/log.zig");

var reaper_warn_limiter = log.RateLimiter.init(log.RateLimiter.DEFAULT_INTERVAL_NS);

// 即使 App 上下文已从全局运行时查找中移除，它仍归清理逻辑所有。
// 使用前请校验其完整代次。
fn teardownConnection(app: *App, conn_id: u64, abort: bool) !void {
    if (app_handle.global().resolve(conn_id)) |binding| {
        const identity = app.app_runtime_handle orelse return error.BadFd;
        if (!binding.runtime.same(identity)) return error.BadFd;
        const ctx = app.app_context orelse return error.BadFd;
        if (binding.shard_index >= ctx.stack_runtime.app_shards.len) return error.BadFd;
        // 入口已停止；其命令通道 worker 可能已退出。
        // 应使用分片的加锁操作，而不是提交新命令。
        const protocol = ctx.stack_runtime.app_shards[binding.shard_index].protocol;
        if (abort) return protocol.abort(conn_id);
        return protocol.close(conn_id);
    }
    if (abort) return zig_api.abort(conn_id);
    return zig_api.close(conn_id);
}

pub const CascadeReaper = struct {
    /// 调用方必须先停止入口并排空生产者，然后再回收。
    pub fn reclaimApp(app: *App, is_crash: bool) ReclamationStats {
        const start_time = os_compat.time.nanoTimestamp();
        var stats = ReclamationStats{
            .app_id = app.app_id,
            .pid = app.pid,
            .is_crash = is_crash,
        };

        // 阶段 1: 扫描并强制重置未还的 PacketBuf / SHM 租约与未决报文
        stats.reclaimed_tx_buffers = app.drainTxRetryBuffers();
        stats.reclaimed_rx_buffers = app.drainCommittedRxBuffers();

        // 注册 PID 已死亡或快照未加锁，都不能证明
        // 继承或转移的映射已停止访问 UDP
        // 描述符。不要重置其单元或释放其缓冲区。
        // 为这些映射保留 App/pool 是另一项生命周期
        // 要求；仅在此处跳过恢复并不能满足它。

        if (app.app_context) |ctx| {
            while (ctx.popRuntimeData()) |item| {
                ctx.releaseRuntimeLeaseOnOwner(item.lease);
                stats.reclaimed_leases += 1;
            }
            ctx.drainRuntimeReleases();
        }

        // 阶段 2: 扫描所属所有连接并执行强制终止 (TCP RST) 或优雅关闭 (FIN)
        var abort_fail_count: usize = 0;
        var close_fail_count: usize = 0;
        app.conns_lock.lock();
        for (app.conns.items) |conn_id| {
            if (is_crash) {
                teardownConnection(app, conn_id, true) catch |abort_err| {
                    abort_fail_count += 1;
                    teardownConnection(app, conn_id, false) catch |close_err| {
                        close_fail_count += 1;
                        stats.failed_connections += 1;
                        log.warnRateLimited(&reaper_warn_limiter, "cascade_reaper: abort failed ({}) and fallback close failed ({}) for conn_id={}", .{ abort_err, close_err, conn_id });
                        continue;
                    };
                };
            } else {
                teardownConnection(app, conn_id, false) catch |close_err| {
                    close_fail_count += 1;
                    stats.failed_connections += 1;
                    log.warnRateLimited(&reaper_warn_limiter, "cascade_reaper: close failed ({}) for conn_id={}", .{ close_err, conn_id });
                    continue;
                };
            }
            stats.reclaimed_connections += 1;
        }
        app.conns_lock.unlock();

        if (abort_fail_count > 0 or close_fail_count > 0) {
            std.log.warn("cascade_reaper: reclaimApp app_id={} encountered failures: abort_fails={} close_fails={}", .{ stats.app_id, abort_fail_count, close_fail_count });
        }

        // 阶段 3: 重置借出池代次与空闲栈，随后解除 SHM 共享内存映射
        if (app.has_shm_pool and !app.pool_closed) {
            _ = app.shm_pool.resetLendPool();
        }
        stats.reclaimed_tx_buffers += app.closePool();

        const end_time = os_compat.time.nanoTimestamp();
        stats.duration_us = @intCast(@max(0, @divFloor(end_time - start_time, 1000)));

        std.log.warn("APP_LIFECYCLE|event=cascade_reclaim|app_id={}|pid={}|is_crash={}|conns={}|conn_failures={}|leases={}|rx_bufs={}|tx_bufs={}|duration_us={}", .{
            stats.app_id,
            stats.pid,
            stats.is_crash,
            stats.reclaimed_connections,
            stats.failed_connections,
            stats.reclaimed_leases,
            stats.reclaimed_rx_buffers,
            stats.reclaimed_tx_buffers,
            stats.duration_us,
        });

        return stats;
    }
};

test "cascade_reaper: CascadeReaper basic structure and reclamation stats validation" {
    const stats = ReclamationStats{
        .app_id = 42,
        .pid = 12345,
        .is_crash = true,
        .reclaimed_connections = 10,
        .reclaimed_leases = 20,
        .reclaimed_rx_buffers = 5,
        .reclaimed_tx_buffers = 2,
        .duration_us = 12,
    };
    try std.testing.expectEqual(@as(u32, 42), stats.app_id);
    try std.testing.expectEqual(@as(i32, 12345), stats.pid);
    try std.testing.expect(stats.is_crash);
    try std.testing.expectEqual(@as(u32, 10), stats.reclaimed_connections);
    try std.testing.expectEqual(@as(u32, 20), stats.reclaimed_leases);
}
