//! AppProtocolRuntime 连接会话回收（protocol_reclaim）。
//!
//! 负责增量扫描与回收已关闭的 App 连接：
//! - 释放超时但未正常关闭的 stale 连接
//! - 强制解绑残留的 zlink_conn 句柄
//! - 触发 UDS 层的 opaque conn 回收回调

const std = @import("std");
const zlink = @import("zlink");
const app_protocol_runtime = @import("../app/app_protocol_runtime.zig");
const AppProtocolRuntime = app_protocol_runtime.AppProtocolRuntime;
const ReclaimConnFn = app_protocol_runtime.ReclaimConnFn;
const app_handle = @import("../app/app_handle.zig");
const session_mod = @import("../../core/session.zig");
const completion = @import("../../core/completion.zig");

pub fn setReclaimConnCallback(self: *AppProtocolRuntime, callback: ReclaimConnFn, user_data: ?*anyopaque) void {
    self.reclaim_conn_fn = callback;
    self.reclaim_conn_user_data = user_data;
}

const util = @import("../../common/util.zig");

/// 最近一次 reclaim 的 wall-clock 节流日志时间（每次调用 check）。
threadlocal var last_diag_ms: i128 = 0;

/// 批量执行 zlink_conn 解绑与 slot 销毁（含 UDS 侧 opaque token 回收）。
/// 调用方持有 protocol lock；在批量数组满 64 时循环内调用，最后再 flush 一次。
fn flushReclaimBatch(
    self: *AppProtocolRuntime,
    sessions: *session_mod.SessionTable,
    to_unbind: []const u64,
    to_destroy: []const u64,
) void {
    for (to_unbind) |local_id| {
        if (sessions.getConn(local_id)) |conn| {
            if (conn.zlink_conn) |zconn| {
                if (self.context.protocolEngine()) |engine| {
                    engine.purgeConn(zconn);
                }
            }
        }
        sessions.unbindZlinkConn(local_id);
    }
    for (to_destroy) |local_id| {
        // 在对象仍绑定期间捕获 opaque token。
        // destroyConn 后本地会话槽不再可解析，
        // 之后生成会悄悄跳过 UDS eventfd 清理。
        const opaque_conn = if (self.reclaim_conn_fn != null)
            self.opaqueObject(.conn, local_id) catch null
        else
            null;
        if (sessions.getConn(local_id)) |conn| {
            // 陈旧的已连接会话没有终端事件来驱动
            // 常规关闭计数器。在销毁前关闭它，使
            // alloc/established/close/destroy 保持守恒。
            if (conn.state == .connected) {
                conn.markClosed();
                conn.noteTerminal(.closed);
                conn.terminal_pending_behind_staged = false;
                if (self.completion_fn) |cb| {
                    if (self.completion_user_data) |ud| {
                        if (opaque_conn) |conn_handle| {
                            cb(ud, completion.Completion{
                                .typ = .closed,
                                .worker = @intCast(self.app.slot),
                                .conn_id = conn_handle,
                                .listener_id = null,
                            });
                        }
                    }
                }
            }
        }
        sessions.destroyConn(local_id);
        if (self.reclaim_conn_fn) |callback| {
            if (opaque_conn) |conn_handle| callback(self.reclaim_conn_user_data, conn_handle);
        }
        // 即使未安装 UDS 回收回调，绑定仍归此 runtime 所有
        // （单元测试与非 UDS 嵌入）。不要在
        // SessionTable 槽销毁后留下陈旧的
        // opaque token。
        _ = app_handle.global().unbindObject(self.app, .conn, self.shard_index, local_id);
        self.invalidateConnHandleCache(local_id);
    }
}

/// 立即释放单个已关闭的连接 slot（由 terminal completion 确认消费后直接触发）。
/// 无需等待定时器，实现 0ms 极速回收。
pub fn reclaimSingleConn(self: *AppProtocolRuntime, local_id: u64) void {
    self.lockProtocol();
    defer self.unlockProtocol();

    reclaimSingleConnLocked(self, local_id);
}

/// 在 App worker 停止后回收每个剩余连接。
/// 关闭不能依赖周期性已关闭连接清扫，且必须在
/// AppProtocolRuntime.deinit 撤销 runtime 的 opaque 句柄前运行。
pub fn reclaimAllConnsForTeardown(self: *AppProtocolRuntime) usize {
    self.lockProtocol();
    defer self.unlockProtocol();

    const sessions = &self.context.sessions;
    if (sessions.countConns() == 0) return 0;
    var reclaimed: usize = 0;
    var local_id: usize = 0;
    while (local_id < sessions.max_conns) : (local_id += 1) {
        if (!sessions.conn_in_use.isSet(local_id)) continue;
        reclaimSingleConnLocked(self, @intCast(local_id));
        reclaimed += 1;
    }
    return reclaimed;
}

fn reclaimSingleConnLocked(self: *AppProtocolRuntime, local_id: u64) void {
    const sessions = &self.context.sessions;
    if (local_id >= sessions.max_conns or !sessions.conn_in_use.isSet(local_id)) return;

    const opaque_conn = if (self.reclaim_conn_fn != null)
        self.opaqueObject(.conn, local_id) catch null
    else
        null;

    if (sessions.getConn(local_id)) |conn| {
        if (conn.zlink_conn) |zconn| {
            if (self.context.protocolEngine()) |engine| {
                engine.purgeConn(zconn);
            }
        }
    }
    sessions.unbindZlinkConn(local_id);
    sessions.destroyConn(local_id);
    if (self.reclaim_conn_fn) |callback| {
        if (opaque_conn) |conn_handle| callback(self.reclaim_conn_user_data, conn_handle);
    }
    _ = app_handle.global().unbindObject(self.app, .conn, self.shard_index, local_id);
    self.invalidateConnHandleCache(local_id);
}

pub fn reclaimClosedConns(self: *AppProtocolRuntime, now_ns: u64, budget: usize) usize {
    const sessions = &self.context.sessions;
    const max = sessions.max_conns;
    if (max == 0) return 0;
    // 快速回收超时：给底层协议引擎 10ms 排水时间（完成数据和 FIN 发送），
    // 相比原 100ms 提速 10 倍，同时彻底杜绝过早 purge 导致响应报文截断丢弃。
    // 关闭路径超时由配置驱动（默认 10ms / 100ms），不再写死在回收循环内。
    const TERMINAL_TIMEOUT_NS: u64 = @as(u64, self.cfg.protocol_reclaim_terminal_drain_ms) * std.time.ns_per_ms;
    const STALE_CONN_TIMEOUT_NS: u64 = @as(u64, self.cfg.protocol_reclaim_stale_timeout_ms) * std.time.ns_per_ms;
    const CLOSED_FORCE_TIMEOUT_NS: u64 = TERMINAL_TIMEOUT_NS;
    const LEAK_SCAN_COOLDOWN_NS: u64 = STALE_CONN_TIMEOUT_NS;

    self.lockProtocol();
    defer self.unlockProtocol();

    var reclaimed: usize = 0;
    var to_unbind_zlink: [64]u64 = undefined;
    var unbind_count: usize = 0;
    var to_destroy: [64]u64 = undefined;
    var destroy_count: usize = 0;

    // 自适应回收预算：当积压的待回收连接数较多时自动扩展单次处理预算，防止 50k+ 并发下 close_pending_gc 积压
    const effective_budget = if (sessions.stale_count > 512)
        @max(budget, @min(sessions.stale_count / 4, @as(usize, self.cfg.protocol_reclaim_budget_cap)))
    else
        budget;

    // P1-PERF 2026-09-08: 主路径从 stale 链表取已关闭连接（O(#stale)），
    // 替代每轮全表 131072 槽位扫描。空闲/稀疏期 stale_count==0 时直接返回，
    // 回收开销降为 0。
    // 使用 inspect_limit 限制单轮检查次数，防止未超时连接 pushStale 后在同一次调用中被无限重取。
    var inspect_limit: usize = @min(sessions.stale_count, effective_budget * 4);
    while (inspect_limit > 0 and sessions.stale_count > 0 and reclaimed < effective_budget) {
        inspect_limit -= 1;
        const slot = sessions.popStale() orelse break;
        const conn = &sessions.conns[slot];
        if (!sessions.conn_in_use.isSet(slot)) continue;

        const closed_for = if (conn.closed_at_ns != 0 and now_ns >= conn.closed_at_ns)
            now_ns - conn.closed_at_ns
        else
            0;
        const closed_force_clean = conn.state == .closed and (closed_for >= CLOSED_FORCE_TIMEOUT_NS or conn.zlink_conn == null);
        const engine_has_conn = conn.zlink_conn != null;
        const no_pending_events = !conn.terminalIsPending() and !conn.hasStagedDescriptor();
        // 关键：若连接持有 engine 连接，必须等待 10ms 排水时间保证响应与 FIN 已物理发出；若已脱离引擎则可立即释放进栈
        const safe_to_unbind = (!engine_has_conn and no_pending_events) or
            conn.terminalIsTimedOut(now_ns, TERMINAL_TIMEOUT_NS) or
            closed_force_clean;
        const terminal_clean = conn.state == .closed and
            (no_pending_events or conn.terminalIsTimedOut(now_ns, TERMINAL_TIMEOUT_NS) or closed_force_clean);
        const can_clean = terminal_clean or closed_force_clean;
        const force_clean = can_clean and engine_has_conn and safe_to_unbind;
        if (force_clean) {
            if (unbind_count == to_unbind_zlink.len) {
                flushReclaimBatch(self, sessions, to_unbind_zlink[0..unbind_count], to_destroy[0..destroy_count]);
                unbind_count = 0;
                destroy_count = 0;
            }
            to_unbind_zlink[unbind_count] = slot;
            unbind_count += 1;
        }
        const effective_can_clean = can_clean and (force_clean or !engine_has_conn);
        if (effective_can_clean) {
            if (destroy_count == to_destroy.len) {
                flushReclaimBatch(self, sessions, to_unbind_zlink[0..unbind_count], to_destroy[0..destroy_count]);
                unbind_count = 0;
                destroy_count = 0;
            }
            to_destroy[destroy_count] = slot;
            destroy_count += 1;
            reclaimed += 1;
        } else {
            // 尚不可回收（terminal 未到超时 / 仍持有 engine 连接）：
            // 挂回链表尾部，下一轮从尾继续推进，避免全表扫描等待期。
            sessions.pushStale(slot);
        }
    }

    // P1-PERF 2026-09-08: connected 泄漏兜底扫描改为节流（≥1s 一次）。
    // 正常关闭路径已全部走 stale 链表；此处仅防护“引擎脱离但从未发
    // closed 事件”的异常连接（原全表扫描的语义子集），空闲期零成本。
    if (reclaimed < budget and
        (now_ns == 0 or self.last_reclaim_ns == 0 or
            now_ns -% self.last_reclaim_ns >= LEAK_SCAN_COOLDOWN_NS))
    {
        const scan_limit: usize = max;
        var idx = self.reclaim_cursor;
        var scanned: usize = 0;
        while (scanned < scan_limit and reclaimed < budget) {
            scanned += 1;
            if (sessions.conn_in_use.isSet(idx)) {
                const conn = &sessions.conns[idx];
                const stale_connected = conn.state == .connected and
                    conn.connected_at_ns != 0 and now_ns >= conn.connected_at_ns and
                    (now_ns - conn.connected_at_ns) >= STALE_CONN_TIMEOUT_NS;
                if (stale_connected and conn.zlink_conn == null) {
                    if (unbind_count == to_unbind_zlink.len) {
                        flushReclaimBatch(self, sessions, to_unbind_zlink[0..unbind_count], to_destroy[0..destroy_count]);
                        unbind_count = 0;
                        destroy_count = 0;
                    }
                    to_unbind_zlink[unbind_count] = @intCast(idx);
                    unbind_count += 1;
                    if (destroy_count == to_destroy.len) {
                        flushReclaimBatch(self, sessions, to_unbind_zlink[0..unbind_count], to_destroy[0..destroy_count]);
                        unbind_count = 0;
                        destroy_count = 0;
                    }
                    to_destroy[destroy_count] = @intCast(idx);
                    destroy_count += 1;
                    reclaimed += 1;
                }
            }
            idx = (idx + 1) % max;
            if (idx == self.reclaim_cursor) break;
        }
        self.reclaim_cursor = idx;
    }
    self.last_reclaim_ns = now_ns;

    if (reclaimed > 0) {
        const now_ms = @divTrunc(@as(i128, @intCast(util.monotonicNowNs())), std.time.ns_per_ms);
        if (now_ms - last_diag_ms >= 1000) {
            last_diag_ms = now_ms;
            std.log.warn("APP_RECLAIM|app_id={d}|shard={d}|reclaimed={d}|stale_pending={d}", .{
                self.app.slot, self.shard_index, reclaimed, sessions.stale_count,
            });
        }
    }

    flushReclaimBatch(self, sessions, to_unbind_zlink[0..unbind_count], to_destroy[0..destroy_count]);
    return reclaimed;
}
