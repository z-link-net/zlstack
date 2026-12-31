//! mgmt_app_runtime.zig — AppRuntime 文本/JSON 与 App 资源快照
//
//! 从 mgmt_server.zig 拆出：app-runtime 视图与 app-resource-json 快照渲染。
//! 由 mgmt_server.zig 与内联测试引用以保持输出契约不变。

const std = @import("std");
const runtime = @import("../runtime/core/init.zig");
const zabi = @import("zlstack_abi");
const shm_pool_mod = zabi.shm_pool;
const uds_app = @import("../ipc/uds/app.zig");
const uds_state = @import("../ipc/uds/state.zig");
const app_registry = @import("../ipc/uds/app_registry.zig");
const sched = @import("../ipc/uds/state_schedule.zig");
const swallowed = @import("../common/swallowed.zig");

pub fn writeAppRuntimeText(writer: anytype, rt: *runtime.StackRuntime) void {
    var empty: [0]runtime.DebugAppRuntimeInfo = .{};
    const sizing = rt.debugAppRuntimeSnapshot(empty[0..]);
    const infos = std.heap.page_allocator.alloc(runtime.DebugAppRuntimeInfo, sizing.total_count) catch {
        writer.writeAll("app_runtime_snapshot_error=allocation_failed\n") catch {
            swallowed.note(.mgmt_io);
        };
        return;
    };
    defer std.heap.page_allocator.free(infos);
    const snapshot = rt.debugAppRuntimeSnapshot(infos);
    writer.print("APP_RUNTIME_COUNT {d} COPIED {d} TRUNCATED {}\n", .{ snapshot.total_count, snapshot.copied_count, snapshot.truncated() }) catch {
        swallowed.note(.mgmt_io);
    };
    writer.writeAll("APP_ID RUNTIME_SLOT GENERATION RUNNING INGRESS PORTS FLOWS INGRESS_DEPTH COMPLETION_DEPTH DATA_DEPTH RELEASE_DEPTH ACCEPT_DEPTH LANES SPSC_RESERVE_OK SPSC_RESERVE_FAIL SPSC_COMMIT_OK SPSC_COMMIT_FAIL SPSC_DETACH SPSC_CONSUME SPSC_RESERVED SPSC_COMMITTED SPSC_CANCELED SPSC_PENDING SPSC_LANES SPSC_READY SPSC_DEPTH SPSC_MAX_DEPTH SPSC_POPS SPSC_SCHEDULE_ROUNDS SPSC_SCHEDULED_PICKS SPSC_ROTATED_PICKS SPSC_MAX_READY_WAIT_ROUNDS SPSC_READY_WAIT_VIOLATIONS PROTO_RX PROTO_TX PROTO_TCP PROTO_DROP PROTO_LISTENER_HIT PROTO_LISTENER_MISS PROTO_TX_PUSH PROTO_TX_PUSH_FAIL PROTO_EVENT_DEPTH PROTO_EVENT_DROPPED PROTO_TX_RING_DEPTH WORKER_ROUNDS WORKER_BUSY WORKER_IDLE WORKER_TYPED WORKER_RAW WORKER_DRIVE WORKER_RX_YIELD WORKER_ROUTE_YIELD WORKER_EVENT_PRESSURE_YIELD WORKER_RX_NS WORKER_ROUTE_NS WORKER_DRIVE_NS WORKER_RECLAIM_NS WORKER_TX_NS PHYSICAL_OWNER FAILURE_REASON\n") catch {
        swallowed.note(.mgmt_io);
    };
    for (infos[0..snapshot.copied_count]) |info| {
        writer.print("{d} {d} {d} {} {} {d} {d} {d} {d} {d} {d} {d} {d} ", .{
            info.app_id,
            info.runtime_slot,
            info.generation,
            info.running,
            info.ingress_running,
            info.port_count,
            info.flow_count,
            info.ingress_depth,
            info.completion_depth,
            info.runtime_data_depth,
            info.runtime_release_depth,
            info.pending_accept_depth,
            info.app_runtime_io_lane_count,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        writer.print("{d} {d} {d} {d} {d} {d} {d} {d} {d} {d} ", .{
            info.rx_spsc_reserve_ok,
            info.rx_spsc_reserve_fail,
            info.rx_spsc_commit_ok,
            info.rx_spsc_commit_fail,
            info.rx_spsc_source_detach,
            info.rx_spsc_target_consume,
            info.rx_spsc_reserved,
            info.rx_spsc_committed,
            info.rx_spsc_canceled,
            info.rx_spsc_pending,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        writer.print("{d} {d} {d} {d} {d} ", .{
            info.rx_spsc_lane_count,
            info.rx_spsc_ready_lane_count,
            info.rx_spsc_total_depth,
            info.rx_spsc_max_depth,
            info.rx_spsc_total_pops,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        writer.print("{d} {d} {d} {d} {d} ", .{
            info.rx_spsc_schedule_rounds,
            info.rx_spsc_scheduled_picks,
            info.rx_spsc_rotated_picks,
            info.rx_spsc_max_ready_wait_rounds,
            info.rx_spsc_ready_wait_violations,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        const lane_count = @min(info.rx_spsc_lane_count, info.rx_spsc_lane_queue_ids.len);
        writer.writeAll("SPSC_LANES=") catch {
            swallowed.note(.mgmt_io);
        };
        for (info.rx_spsc_lane_queue_ids[0..lane_count], 0..) |queue_id, lane_index| {
            if (lane_index != 0) writer.writeAll(",") catch {
                swallowed.note(.mgmt_io);
            };
            writer.print("q{d}:depth={d}:max={d}:pops={d}", .{
                queue_id,
                info.rx_spsc_lane_depths[lane_index],
                info.rx_spsc_lane_max_depths[lane_index],
                info.rx_spsc_lane_pops[lane_index],
            }) catch {
                swallowed.note(.mgmt_io);
            };
        }
        writer.writeAll(" ") catch {
            swallowed.note(.mgmt_io);
        };
        writer.print("{d} {d} {d} {d} {d} {d} {d} {d} {d} {d} {d} ", .{
            info.protocol_rx_frames,
            info.protocol_tx_frames,
            info.protocol_tcp_segments,
            info.protocol_dropped_frames,
            info.protocol_listener_lookup_hits,
            info.protocol_listener_lookup_misses,
            info.protocol_stage_tx_push_ok,
            info.protocol_stage_tx_push_fail,
            info.protocol_event_queue_depth,
            info.protocol_event_queue_dropped,
            info.protocol_tx_ring_depth,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        writer.print("{d} {d} {d} {d} {d} {d} {d} {d} {d} {d} {d} {d} {d} {d} ", .{
            info.worker_rounds,
            info.worker_busy_rounds,
            info.worker_idle_rounds,
            info.worker_typed_items,
            info.worker_raw_items,
            info.worker_drive_calls,
            info.worker_rx_budget_yields,
            info.worker_route_budget_yields,
            info.worker_event_pressure_yields,
            info.worker_rx_ns,
            info.worker_route_ns,
            info.worker_drive_ns,
            info.worker_reclaim_ns,
            info.worker_tx_ns,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        if (info.physical_owner_count == 0) {
            writer.writeAll("none") catch {
                swallowed.note(.mgmt_io);
            };
        } else {
            for (info.physical_owner_queue_ids[0..info.physical_owner_count], 0..) |queue_id, index| {
                if (index != 0) writer.writeAll(",") catch {
                    swallowed.note(.mgmt_io);
                };
                writer.print("q{d}/owner{d}", .{ queue_id, info.physical_owner_ids[index] }) catch {
                    swallowed.note(.mgmt_io);
                };
            }
        }
        writer.print(" {s}\n", .{@tagName(info.failure_reason)}) catch {
            swallowed.note(.mgmt_io);
        };
    }
}

pub fn writeAppRuntimeJson(writer: anytype, rt: *runtime.StackRuntime) void {
    var empty: [0]runtime.DebugAppRuntimeInfo = .{};
    const sizing = rt.debugAppRuntimeSnapshot(empty[0..]);
    const infos = std.heap.page_allocator.alloc(runtime.DebugAppRuntimeInfo, sizing.total_count) catch {
        writer.writeAll("{\"error\":\"allocation_failed\"}\n") catch {
            swallowed.note(.mgmt_io);
        };
        return;
    };
    defer std.heap.page_allocator.free(infos);
    const snapshot = rt.debugAppRuntimeSnapshot(infos);
    writer.print("{{\"app_runtime_count\":{d},\"copied_count\":{d},\"truncated\":{},\"app_runtimes\":[", .{
        snapshot.total_count, snapshot.copied_count, snapshot.truncated(),
    }) catch {
        swallowed.note(.mgmt_io);
    };
    for (infos[0..snapshot.copied_count], 0..) |info, index| {
        if (index != 0) writer.writeAll(",") catch {
            swallowed.note(.mgmt_io);
        };
        writer.print("{{\"app_id\":{d},\"runtime_slot\":{d},\"generation\":{d},\"running\":{},\"ingress_running\":{},\"port_count\":{d},\"flow_count\":{d},\"ingress_depth\":{d},\"completion_depth\":{d},\"runtime_data_depth\":{d},\"runtime_release_depth\":{d},\"pending_accept_depth\":{d},\"app_runtime_io_lane_count\":{d},\"rx_spsc_reserve_ok\":{d},\"rx_spsc_reserve_fail\":{d},\"rx_spsc_commit_ok\":{d},\"rx_spsc_commit_fail\":{d},\"rx_spsc_source_detach\":{d},\"rx_spsc_target_consume\":{d},\"rx_spsc_reserved\":{d},\"rx_spsc_committed\":{d},\"rx_spsc_canceled\":{d},\"rx_spsc_pending\":{d}", .{
            info.app_id,                info.runtime_slot,         info.generation,                info.running,                info.ingress_running,
            info.port_count,            info.flow_count,           info.ingress_depth,             info.completion_depth,       info.runtime_data_depth,
            info.runtime_release_depth, info.pending_accept_depth, info.app_runtime_io_lane_count, info.rx_spsc_reserve_ok,     info.rx_spsc_reserve_fail,
            info.rx_spsc_commit_ok,     info.rx_spsc_commit_fail,  info.rx_spsc_source_detach,     info.rx_spsc_target_consume, info.rx_spsc_reserved,
            info.rx_spsc_committed,     info.rx_spsc_canceled,     info.rx_spsc_pending,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        writer.print(",\"rx_spsc_lane_count\":{d},\"rx_spsc_ready_lane_count\":{d},\"rx_spsc_total_depth\":{d},\"rx_spsc_max_depth\":{d},\"rx_spsc_total_pops\":{d},\"rx_spsc_schedule_rounds\":{d},\"rx_spsc_scheduled_picks\":{d},\"rx_spsc_rotated_picks\":{d},\"rx_spsc_max_ready_wait_rounds\":{d},\"rx_spsc_ready_wait_violations\":{d},\"protocol_rx_frames\":{d},\"protocol_tx_frames\":{d},\"protocol_tcp_segments\":{d},\"protocol_dropped_frames\":{d},\"protocol_listener_lookup_hits\":{d},\"protocol_listener_lookup_misses\":{d},\"protocol_stage_tx_push_ok\":{d},\"protocol_stage_tx_push_fail\":{d},\"protocol_event_queue_depth\":{d},\"protocol_event_queue_dropped\":{d},\"protocol_tx_ring_depth\":{d},\"worker_event_pressure_yields\":{d}", .{
            info.rx_spsc_lane_count,
            info.rx_spsc_ready_lane_count,
            info.rx_spsc_total_depth,
            info.rx_spsc_max_depth,
            info.rx_spsc_total_pops,
            info.rx_spsc_schedule_rounds,
            info.rx_spsc_scheduled_picks,
            info.rx_spsc_rotated_picks,
            info.rx_spsc_max_ready_wait_rounds,
            info.rx_spsc_ready_wait_violations,
            info.protocol_rx_frames,
            info.protocol_tx_frames,
            info.protocol_tcp_segments,
            info.protocol_dropped_frames,
            info.protocol_listener_lookup_hits,
            info.protocol_listener_lookup_misses,
            info.protocol_stage_tx_push_ok,
            info.protocol_stage_tx_push_fail,
            info.protocol_event_queue_depth,
            info.protocol_event_queue_dropped,
            info.protocol_tx_ring_depth,
            info.worker_event_pressure_yields,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        writer.print(",\"worker_pull_rounds\":{d},\"worker_pull_empty_rounds\":{d},\"worker_pull_nonempty_rounds\":{d},\"worker_pull_lane_scans\":{d},\"worker_pull_items\":{d},\"worker_pull_wait_ns\":{d},\"worker_pull_wake_suppressed\":{d}", .{
            info.worker_pull_rounds,
            info.worker_pull_empty_rounds,
            info.worker_pull_nonempty_rounds,
            info.worker_pull_lane_scans,
            info.worker_pull_items,
            info.worker_pull_wait_ns,
            info.worker_pull_wake_suppressed,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        writer.print(",\"direct_tx_consumed\":{d},\"direct_tx_bytes\":{d},\"direct_tx_dropped\":{d},\"direct_tx_retries\":{d},\"direct_tx_lane_age_ns_sum\":{d},\"direct_tx_lane_age_ns_max\":{d},\"direct_tx_send_ns_sum\":{d},\"direct_tx_send_ns_max\":{d},\"direct_tx_budget_yields\":{d},\"direct_tx_pending_full\":{d}", .{
            info.direct_tx_consumed,
            info.direct_tx_bytes,
            info.direct_tx_dropped,
            info.direct_tx_retries,
            info.direct_tx_lane_age_ns_sum,
            info.direct_tx_lane_age_ns_max,
            info.direct_tx_send_ns_sum,
            info.direct_tx_send_ns_max,
            info.direct_tx_budget_yields,
            info.direct_tx_pending_full,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        writer.print(",\"rx_buf_cache_local_hits\":{d},\"rx_buf_cache_refill_batches\":{d},\"rx_buf_cache_refill_starvation\":{d},\"rx_buf_cache_remote_return_batches\":{d},\"rx_buf_cache_remote_return_buffers\":{d},\"rx_buf_cache_occupancy_max\":{d},\"direct_tx_pending_max\":{d},\"failure_reason\":\"{s}\",\"physical_owners\":[", .{
            info.rx_buf_cache_local_hits,
            info.rx_buf_cache_refill_batches,
            info.rx_buf_cache_refill_starvation,
            info.rx_buf_cache_remote_return_batches,
            info.rx_buf_cache_remote_return_buffers,
            info.rx_buf_cache_occupancy_max,
            info.direct_tx_pending_max,
            @tagName(info.failure_reason),
        }) catch {
            swallowed.note(.mgmt_io);
        };
        for (info.physical_owner_queue_ids[0..info.physical_owner_count], 0..) |queue_id, owner_index| {
            if (owner_index != 0) writer.writeAll(",") catch {
                swallowed.note(.mgmt_io);
            };
            writer.print("{{\"queue_id\":{d},\"owner_id\":{d}}}", .{ queue_id, info.physical_owner_ids[owner_index] }) catch {
                swallowed.note(.mgmt_io);
            };
        }
        writer.writeAll("]}") catch {
            swallowed.note(.mgmt_io);
        };
    }
    writer.writeAll("]}\n") catch {
        swallowed.note(.mgmt_io);
    };
}

pub const AppResourceSnapshot = struct {
    app_id: u32,
    app_pid: i32,
    connections: usize,
    drain_shard: u16,
    tx_scheduled: bool,
    tx_work_pending: bool,
    tx_write_index: u64,
    tx_read_index: u64,
    rx_subring_count: usize,
    rx_subrings: [shm_pool_mod.MAX_SHM_SHARDS]RxSubringSnapshot,
};

pub const RxSubringSnapshot = struct {
    shard_id: u32,
    capacity: u32,
    write_index: u64,
    read_index: u64,
};

/// 调用时须持有 App 列表互斥锁。App 生命周期由该锁保护；
/// 连接数在嵌套的每 App 锁下读取。保持锁顺序
/// global_apps_lock -> conns_lock，与交接和 epoll 注册一致。
fn snapshotAppResourceLocked(apps: []*uds_app.App, pid: i32) ?AppResourceSnapshot {
    for (apps) |app| {
        if (app.pid != pid) continue;

        app.conns_lock.lock();
        const connections = app.conns.items.len;
        app.conns_lock.unlock();

        var rx_subrings: [shm_pool_mod.MAX_SHM_SHARDS]RxSubringSnapshot = undefined;
        const ring_count = @min(app.shm_pool.rx_sub_rings.len, shm_pool_mod.MAX_SHM_SHARDS);
        for (app.shm_pool.rx_sub_rings[0..ring_count], 0..) |*ring, idx| {
            // 这些是独立的 acquire 加载，刻意不构成
            // 同步对，也不代表 App 侧处理已完成。
            rx_subrings[idx] = .{
                .shard_id = @intCast(idx),
                .capacity = app.shm_pool.sub_ring_capacity,
                .write_index = ring.write_index.load(.acquire),
                .read_index = ring.read_index.load(.acquire),
            };
        }

        return .{
            .app_id = app.app_id,
            .app_pid = app.pid,
            .connections = connections,
            .drain_shard = app.drain_shard,
            .tx_scheduled = uds_state.appTxScheduled(app),
            .tx_work_pending = if (app.drain_shard < uds_state.MAX_SHARDS) sched.flags.hot[app.drain_shard].tx_work_pending.load(.acquire) else false,
            .tx_write_index = app.shm_pool.header.tx_write_index.load(.acquire),
            .tx_read_index = app.shm_pool.header.tx_read_index.load(.acquire),
            .rx_subring_count = ring_count,
            .rx_subrings = rx_subrings,
        };
    }
    return null;
}

pub fn snapshotAppResourceByPid(apps: *std.ArrayList(*uds_app.App), apps_lock: *uds_app.Mutex, pid: i32) ?AppResourceSnapshot {
    apps_lock.lock();
    defer apps_lock.unlock();
    return snapshotAppResourceLocked(apps.items, pid);
}

pub fn writeAppResourceSnapshot(writer: anytype, pid: i32, snapshot: ?AppResourceSnapshot) void {
    if (snapshot) |value| {
        writer.print("{{\"app_present\":true,\"app_pid\":{d},\"app_id\":{d},\"connections\":{d},\"drain_shard\":{d},\"tx_scheduled\":{},\"tx_work_pending\":{},\"tx_write_index\":{d},\"tx_read_index\":{d},\"rx_subrings_consistency\":\"independent_atomic_reads\",\"rx_subrings_interpretation\":\"ring_push_pop_including_cleanup_not_app_processing_or_buffer_lease\",\"rx_subrings\":[", .{
            value.app_pid, value.app_id, value.connections, value.drain_shard, value.tx_scheduled, value.tx_work_pending, value.tx_write_index, value.tx_read_index,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        for (value.rx_subrings[0..value.rx_subring_count], 0..) |ring, idx| {
            if (idx != 0) writer.writeAll(",") catch {
                swallowed.note(.mgmt_io);
            };
            writer.print("{{\"shard_id\":{d},\"capacity\":{d},\"write_index\":{d},\"read_index\":{d}}}", .{
                ring.shard_id, ring.capacity, ring.write_index, ring.read_index,
            }) catch {
                swallowed.note(.mgmt_io);
            };
        }
        writer.writeAll("]}\n") catch {
            swallowed.note(.mgmt_io);
        };
    } else {
        writer.print("{{\"app_present\":false,\"app_pid\":{d}}}\n", .{pid}) catch {
            swallowed.note(.mgmt_io);
        };
    }
}

/// 以注册时提供的对端 PID 为键的只读 App 资源快照。
/// 输出刻意只包含具有安全、直接所有权的字段。
pub fn writeAppResourceJson(writer: anytype, it: anytype) void {
    const pid_text = it.next() orelse {
        writer.writeAll("{\"error\":\"missing_pid\",\"app_present\":false}\n") catch {
            swallowed.note(.mgmt_io);
        };
        return;
    };
    const pid = std.fmt.parseInt(i32, pid_text, 10) catch {
        writer.writeAll("{\"error\":\"invalid_pid\",\"app_present\":false}\n") catch {
            swallowed.note(.mgmt_io);
        };
        return;
    };
    if (pid <= 0) {
        writer.writeAll("{\"error\":\"invalid_pid\",\"app_present\":false}\n") catch {
            swallowed.note(.mgmt_io);
        };
        return;
    }

    const snapshot = snapshotAppResourceByPid(&app_registry.registry.global_apps, &app_registry.registry.global_apps_lock, pid);
    writeAppResourceSnapshot(writer, pid, snapshot);
}
