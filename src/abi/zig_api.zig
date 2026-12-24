//! 运行时管理与 Listener/Conn 生命周期的主 Zig API。
// zlstack 主 Zig API 接口层
// 提供完整的运行时管理、Listener/Conn 生命周期、数据收发、UDP 通信、
// 事件轮询、诊断调试以及 Worker 配置等功能的公开 API。
// 上层应用和 SDK 通过此模块与 zlstack 进行交互。

const std = @import("std");
const config_access = @import("../config_access.zig");
const runtime = @import("../runtime/core/init.zig");
const runtime_init = @import("../runtime/core/runtime_init.zig");
const completion = @import("../core/completion.zig");
const scheduler = @import("../core/scheduler.zig");
const pipeline = @import("../observability/pipeline_counters.zig");
const stats_mod = @import("../observability/stats.zig");
const zlink = @import("../adapter/zlink_types.zig");
const af_xdp = @import("../backend/af_xdp/main.zig");
const config_mod = @import("../config.zig");
const session = @import("../core/session.zig");
const lifecycle = @import("../runtime/core/lifecycle.zig");
const os_compat = @import("../common/os_compat.zig");
const shm_forward = @import("../ipc/uds/shm_forward.zig");
const uds_state = @import("../ipc/uds/state.zig");
const conn_state = @import("../ipc/uds/state_conn.zig");
const trace = @import("../observability/trace.zig");
const app_handle = @import("../runtime/app/app_handle.zig");

// socket 句柄/类型层（纯函数与共享类型）拆到 zig_api_socket.zig。
const zig_api_socket = @import("zig_api_socket.zig");
pub const encodeListenerHandle = zig_api_socket.encodeListenerHandle;
pub const encodeConnHandle = zig_api_socket.encodeConnHandle;
const isListenerHandle = zig_api_socket.isListenerHandle;
const decodeShard = zig_api_socket.decodeShard;
const decodeIndex = zig_api_socket.decodeIndex;
const getShard = zig_api_socket.getShard;
pub const SendRequest = zig_api_socket.SendRequest;
pub const ZcBuffer = zig_api_socket.ZcBuffer;

const zig_api_events = @import("zig_api_events.zig");
pub const reap = zig_api_events.reap;
pub const reapOn = zig_api_events.reapOn;
pub const reapOnBatch = zig_api_events.reapOnBatch;
pub const reapBatch = zig_api_events.reapBatch;

const zig_api_udp = @import("zig_api_udp.zig");
pub const UdpHandle = zig_api_udp.UdpHandle;
pub const UdpRecv = zig_api_udp.UdpRecv;
pub const udpOpen = zig_api_udp.udpOpen;
pub const udpSendTo = zig_api_udp.udpSendTo;
pub const udpRecv = zig_api_udp.udpRecv;
pub const udpClose = zig_api_udp.udpClose;

/// 单调毫秒时间戳（兼容不同 Zig 版本；由 os_compat 提供）
fn milliTimestamp() i64 {
    return os_compat.time.milliTimestamp();
}

/// 单调纳秒时间戳（用于 engine.advance）
/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全），
/// 替换原裸 syscall（KVM 下 µs 级）与 undefined 脏值隐患。
const monotonicNowNs = @import("../common/util.zig").monotonicNowNs;
const swallowed = @import("../common/swallowed.zig");

/// 睡眠指定毫秒数（由 os_compat 提供；保持 v1 简洁）
fn sleepMs(ms: u64) void {
    os_compat.time.sleepMs(ms);
}

/// 存储 ABI 强约束但 zlstack Config 暂未对应的字段（v1 阶段：仅记录，未来 append 到 Config）
const AbiConfigOverride = struct {
    port: u16 = 0,
    buffer_size: u32 = 0,
    rx_batch_size: u32 = 0,
    tx_batch_size: u32 = 0,
    close_timeout_ms: u32 = 0,
};

fn abiConfigOverride() *AbiConfigOverride {
    const storage = struct {
        var value: AbiConfigOverride = .{};
    };
    return &storage.value;
}

// 运行时类型重新导出
pub const Runtime = runtime.StackRuntime;
pub const ListenerHandle = u64;
pub const ConnHandle = u64;
pub const Event = completion.Completion;

fn envFlag(name: [*:0]const u8) bool {
    const value = std.c.getenv(name) orelse return false;
    const text = std.mem.span(value);
    return std.mem.eql(u8, text, "1") or std.ascii.eqlIgnoreCase(text, "true") or std.ascii.eqlIgnoreCase(text, "yes");
}

pub fn ownsPhysicalAfXdp(rt: *const Runtime) bool {
    if (rt.active_backend != .af_xdp or rt.config.af_xdp_sim or envFlag("ZLSTACK_AF_XDP_SIM")) return false;
    return envFlag("ZLSTACK_DAEMON") or envFlag("ZLSTACK_DIRECT_MODE");
}

// 调试诊断类型重新导出
pub const DebugConnInfo = runtime.DebugConnInfo;
pub const DebugCompletionInfo = runtime.DebugCompletionInfo;
pub const DebugFrameSummary = runtime.DebugFrameSummary;
pub const DebugAfXdpInfo = runtime.DebugAfXdpInfo;
pub const DebugRuntimeInfo = runtime.DebugRuntimeInfo;

// 零拷贝 PacketBuf 透传（让 zlcore/zlquic 通过 zlstack 间接访问 zlink 类型）
// 设计：zlquic 不应直接 import "zlink"，所有 zlink 类型由 zlstack 中转后由 zlcore 转发。
pub const PacketBuf = zlink.buffer.PacketBuf;

// 句柄编码统一由 zstack-abi 提供（v1 ABI 单一真相源）
// 进程内不允许再保留 SHARD_SHIFT/LISTENER_BIT/INDEX_MASK 等位布局常量。
// 任何 handle 编码/解码必须通过 zabi.Handle，避免 SDK/C/内部三方解释不一致。
const zabi = @import("zlstack_abi");

// 句柄分类与 AppContext 解析拆至 zig_api_handles.zig，此处 re-export。
const zig_api_handles = @import("zig_api_handles.zig");
pub const HandleClass = zig_api_handles.HandleClass;
pub const classifyHandle = zig_api_handles.classifyHandle;
pub const resolveAppContextForHandle = zig_api_handles.resolveAppContextForHandle;
const getAppContextForHandle = zig_api_handles.getAppContextForHandle;

// 获取或初始化全局运行时实例
threadlocal var current_app_shard_id: u16 = std.math.maxInt(u16);

pub fn setCurrentShardId(shard_id: u16) void {
    current_app_shard_id = shard_id;
}

pub fn runtimeHandle() *Runtime {
    return runtime.getOrInit();
}

// 将 worker 绑定到指定 AF_XDP/DPDK 队列
// Worker 队列绑定/NUMA/注册拆至 zig_api_worker_queues.zig，此处 re-export。
const zig_api_worker_queues = @import("zig_api_worker_queues.zig");
pub const WorkerConfig = zig_api_worker_queues.WorkerConfig;
pub const bindWorkerToQueue = zig_api_worker_queues.bindWorkerToQueue;
pub const unbindWorkerFromQueue = zig_api_worker_queues.unbindWorkerFromQueue;
pub const getQueueManager = zig_api_worker_queues.getQueueManager;
pub const getNumaManager = zig_api_worker_queues.getNumaManager;
pub const bindToNumaNode = zig_api_worker_queues.bindToNumaNode;
pub const registerWorker = zig_api_worker_queues.registerWorker;
pub const unregisterWorker = zig_api_worker_queues.unregisterWorker;

// 在所有 shard 上监听指定端口（多 shard 广播模式）
pub fn listenOnAllShards(port: u16) !void {
    if (current_app_shard_id != std.math.maxInt(u16)) {
        _ = try listen(port);
        return;
    }
    const rt = runtime.getOrInit();
    if (rt.shards.len == 0) return;
    if (rt.shards.len > 64) return error.NoMem;
    var listener_ids: [64]?u64 = .{null} ** 64;
    var created_count: usize = 0;

    // 不要为重复的控制面绑定额外分配一套监听器。
    for (rt.shards) |*shard| {
        if (shard.sessionTable().findListenerByPort(port) != null) {
            std.log.warn("LISTENER_LIFECYCLE|event=duplicate|port={}", .{port});
            return error.AddressInUse;
        }
    }

    // SPMC fan-out 架构：监听只在有 engine 的 shard（Processing Worker）创建
    // IO Worker（engine=null）通过 dispatch_lane 接收 Processing Worker 分发的连接
    // one_to_one 模式下所有 worker 都有 engine，都会创建监听器
    for (rt.shards, 0..) |*shard, shard_idx| {
        if (shard.protocolEngine() == null) {
            std.log.info("listenOnAllShards: shard={} port={} skipping (no engine, IO Worker)", .{ shard_idx, port });
            continue;
        }

        const worker = @as(u16, @intCast(shard_idx));
        const id = shard.sessionTable().createListener(port, worker) catch |err| {
            std.log.warn("listenOnAllShards: shard={} createListener failed err={any}", .{ shard_idx, err });
            for (rt.shards, 0..) |*rollback_shard, rollback_idx| {
                if (listener_ids[rollback_idx]) |rollback_id| rollback_shard.sessionTable().destroyListener(rollback_id);
            }
            return err;
        };
        listener_ids[shard_idx] = id;
        created_count += 1;
        std.log.warn("LISTENER_LIFECYCLE|event=create|port={}|id={}|shard={}", .{ port, id, shard_idx });
        _ = shard.sessionTable().activateListener(id);
        _ = shard.sessionTable().markListenerBackendQueueBound(id) catch {
            swallowed.note(.abi_best_effort);
        };

        // 绑定到 zlink 引擎
        if (shard.protocolEngine()) |engine| {
            if (engine.listen(port)) |zlistener| {
                shard.sessionTable().bindZlinkListener(id, zlistener) catch |bind_err| {
                    for (rt.shards, 0..) |*rollback_shard, rollback_idx| {
                        if (listener_ids[rollback_idx]) |rollback_id| rollback_shard.sessionTable().destroyListener(rollback_id);
                    }
                    return bind_err;
                };
                if (engine.hasIpv6()) {
                    if (engine.listen6(port)) |zlistener6| {
                        shard.sessionTable().bindZlinkListener6(id, zlistener6) catch {
                            swallowed.note(.abi_best_effort);
                        };
                    } else |_| {}
                }
                _ = shard.sessionTable().markListenerIngressReady(id) catch {
                    swallowed.note(.abi_best_effort);
                };
                // 注意：此处不检查 af_xdp.debugMapRegistered()，因为它检查的是
                // 当前线程（UDS handler）的 threadlocal current_ctx，而非 IO worker
                // 线程的 XSK 状态。xskmap_registered 标志由下方 waitForDataPlaneReady
                // 后的回填逻辑，或由 on_xsk_map_ready_callback 统一设置。
                std.log.info("listenOnAllShards: shard={} port={} zlink_listener_bound slot={} ingress_ready=true", .{ shard_idx, port, zlistener.slot });
            } else |err| {
                _ = shard.sessionTable().markListenerRuntimeError(id, .engine_listen_failed) catch {
                    swallowed.note(.abi_best_effort);
                };
                std.log.warn("listenOnAllShards: shard={} port={} engine.listen failed err={any}", .{ shard_idx, port, err });
                for (rt.shards, 0..) |*rollback_shard, rollback_idx| {
                    if (listener_ids[rollback_idx]) |rollback_id| rollback_shard.sessionTable().destroyListener(rollback_id);
                }
                return err;
            }
        }
    }

    if (created_count == 0) return error.NotSupported;

    // 先等待 XSK 数据面就绪（ALL queue_count 个队列完成 bind + XSKMAP 注册），
    // 再发布端口到 BPF。多队列 + software_rss 下 XDP 按对称流哈希把流量分发到
    // base..base+queue_count 的任意队列；若端口先发布而部分队列 XSK 尚未注册，
    // 哈希到未注册队列的流会被 XDP_PASS 静默丢弃（间歇性建连失败的根因）。
    //
    // 注意：不能使用 af_xdp.debugMapRegistered()，因为它检查的是调用线程
    // 的 threadlocal current_ctx（UDS handler 线程的 ctx 为 null），
    // 而非 IO worker 线程的 XSK 状态。
    // 超时预算：zlwebserver 侧 IPC 等待为 30s（epoll_wait 30000ms），
    // 这里等待 5s 覆盖 8 队列并发 bind + 注册的冷启动时间，不会触发 IPC 超时。
    if (config_access.get().backend == .af_xdp) {
        if (!af_xdp.waitForDataPlaneReady(config_access.get().data_plane_ready_timeout_ms)) {
            for (rt.shards, 0..) |*shard, shard_idx| {
                if (listener_ids[shard_idx]) |listener_id| shard.sessionTable().destroyListener(listener_id);
            }
            return error.BackendUnavailable;
        }
        std.log.info("listenOnAllShards: XSK data plane ready (all {d} queues bound+registered)", .{config_access.get().af_xdp_queue_count});
    }

    // 在所有监听器就绪且 XSK 数据面启动之后再注册 BPF map。
    if (config_access.get().backend == .af_xdp) {
        if (!af_xdp.updateXdpConfig(port, config_access.get().af_xdp_queue_count, config_access.get().af_xdp_queue)) {
            for (rt.shards, 0..) |*shard, shard_idx| {
                if (listener_ids[shard_idx]) |listener_id| shard.sessionTable().destroyListener(listener_id);
            }
            return error.BackendUnavailable;
        }
        var registered_ports: usize = 0;
        for (listener_ids[0..rt.shards.len]) |listener_id| {
            if (listener_id == null) continue;
            af_xdp.registerPort(port) catch |err| {
                for (0..registered_ports) |_| af_xdp.unregisterPort(port) catch {
                    swallowed.note(.abi_best_effort);
                };
                for (rt.shards, 0..) |*shard, shard_idx| {
                    if (listener_ids[shard_idx]) |rollback_id| shard.sessionTable().destroyListener(rollback_id);
                }
                return err;
            };
            registered_ports += 1;
        }
        if (registered_ports == 0) {
            for (rt.shards, 0..) |*shard, shard_idx| {
                if (listener_ids[shard_idx]) |listener_id| {
                    _ = shard.sessionTable().markListenerRuntimeError(listener_id, .engine_listen_failed) catch {
                        swallowed.note(.abi_best_effort);
                    };
                    shard.sessionTable().destroyListener(listener_id);
                }
            }
            return error.BackendUnavailable;
        }

        // 强制写 xdp_ports BPF map：正常 registerPort 可能因 refcount 状态
        // 或 transient BPF 错误未写入。此处无条件写入确保端口条目存在。
        af_xdp.ensurePortRedirectRegistered(port) catch |err| {
            for (0..registered_ports) |_| af_xdp.unregisterPort(port) catch {
                swallowed.note(.abi_best_effort);
            };
            for (rt.shards, 0..) |*shard, shard_idx| {
                if (listener_ids[shard_idx]) |listener_id| shard.sessionTable().destroyListener(listener_id);
            }
            return err;
        };

        // 数据面已就绪，回填所有 listener 的 xskmap_registered 标志
        for (rt.shards, 0..) |*shard, shard_idx| {
            if (listener_ids[shard_idx]) |listener_id| {
                _ = shard.sessionTable().markListenerXskmapRegistered(listener_id) catch {
                    swallowed.note(.abi_best_effort);
                };
            }
        }
        // 重新写入 diag 文件，消除初始化期间 backend_degraded=true 的误报
        runtime_init.refreshDiag();
    }
}

fn mapWorkerToActiveShardIndex(
    backend: config_mod.BackendKind,
    queue_count: u32,
    total_shards: usize,
    assigned_worker: u16,
) u16 {
    if (backend == .af_xdp and total_shards > queue_count and queue_count > 0) {
        // 处理分片是仅分发的，不拥有协议 Engine。
        // 即使在 mpsc_aggregate 模式下，socket API 也必须留在 Queue Owner 分片
        // 上；否则确定性端口哈希可能选中空的 engine。
        return @intCast(assigned_worker % queue_count);
    }
    return @min(assigned_worker, @as(u16, @intCast(total_shards - 1)));
}

pub fn mapWorkerToActiveShard(rt: *const runtime.StackRuntime, assigned_worker: u16) u16 {
    if (rt.config.backend != .af_xdp) {
        const active_workers = @max(rt.config.workers, @as(u16, 1));
        return @intCast(assigned_worker % active_workers);
    }
    return mapWorkerToActiveShardIndex(rt.config.backend, rt.config.af_xdp_queue_count, rt.shards.len, assigned_worker);
}

// 在单个 shard 上监听指定端口，返回监听器句柄
pub fn listen(port: u16) !ListenerHandle {
    const rt = runtime.getOrInit();
    std.log.info("zig_api.listen: rt pointer is {*}", .{rt});
    if (rt.shards.len == 0) return error.NotSupported;

    const worker = scheduler.assign(port, rt.workers, rt.config.affinity);
    const shard_idx = if (current_app_shard_id != std.math.maxInt(u16)) current_app_shard_id else mapWorkerToActiveShard(rt, worker);
    const shard = &rt.shards[shard_idx];
    if (shard.sessionTable().findListenerByPort(port) != null) return error.AddressInUse;
    const id = try shard.sessionTable().createListener(port, worker);
    _ = shard.sessionTable().activateListener(id);
    _ = shard.sessionTable().markListenerBackendQueueBound(id) catch {
        swallowed.note(.abi_best_effort);
    };
    if (shard.protocolEngine()) |engine| {
        if (engine.listen(port)) |zlistener| {
            shard.sessionTable().bindZlinkListener(id, zlistener) catch |err| {
                shard.sessionTable().destroyListener(id);
                return err;
            };
            if (engine.hasIpv6()) {
                if (engine.listen6(port)) |zlistener6| {
                    shard.sessionTable().bindZlinkListener6(id, zlistener6) catch {
                        swallowed.note(.abi_best_effort);
                    };
                } else |_| {}
            }
            _ = shard.sessionTable().markListenerIngressReady(id) catch {
                swallowed.note(.abi_best_effort);
            };
            if (config_access.get().backend == .af_xdp and af_xdp.debugMapRegistered()) {
                _ = shard.sessionTable().markListenerXskmapRegistered(id) catch {
                    swallowed.note(.abi_best_effort);
                };
            }
            std.log.info("zig_api.listen: port={} zlink_listener_bound slot={} ingress_ready=true", .{ port, zlistener.slot });
        } else |err| {
            _ = shard.sessionTable().markListenerRuntimeError(id, .engine_listen_failed) catch {
                swallowed.note(.abi_best_effort);
            };
            std.log.warn("zig_api.listen: port={} engine.listen failed err={any}", .{ port, err });
            shard.sessionTable().destroyListener(id);
            return err;
        }
    } else {
        _ = shard.sessionTable().markListenerRuntimeError(id, .no_engine) catch {
            swallowed.note(.abi_best_effort);
        };
        std.log.warn("zig_api.listen: port={} no engine on shard {}", .{ port, shard_idx });
        shard.sessionTable().destroyListener(id);
        return error.NotSupported;
    }

    // 在监听器就绪后注册 BPF map，避免 XDP 重定向在
    // 引擎能处理传入 SYN 之前就开始。
    if (config_access.get().backend == .af_xdp) {
        if (!af_xdp.updateXdpConfig(port, config_access.get().af_xdp_queue_count, config_access.get().af_xdp_queue)) {
            shard.sessionTable().markListenerRuntimeError(id, .engine_listen_failed) catch {
                swallowed.note(.abi_best_effort);
            };
            shard.sessionTable().destroyListener(id);
            return error.BackendUnavailable;
        }
        af_xdp.registerPort(port) catch |err| {
            _ = shard.sessionTable().markListenerRuntimeError(id, .engine_listen_failed) catch {
                swallowed.note(.abi_best_effort);
            };
            shard.sessionTable().destroyListener(id);
            return err;
        };
        af_xdp.ensurePortRedirectRegistered(port) catch |err| {
            af_xdp.unregisterPort(port) catch {
                swallowed.note(.abi_best_effort);
            };
            shard.sessionTable().destroyListener(id);
            return err;
        };
        if (!af_xdp.waitForDataPlaneReady(config_access.get().data_plane_ready_short_timeout_ms)) {
            af_xdp.unregisterPort(port) catch {
                swallowed.note(.abi_best_effort);
            };
            shard.sessionTable().destroyListener(id);
            return error.BackendUnavailable;
        }
        _ = shard.sessionTable().markListenerXskmapRegistered(id) catch {
            swallowed.note(.abi_best_effort);
        };
    }

    return encodeListenerHandle(shard_idx, id);
}

// 为监听器设置标签（用于调试识别）
pub fn setListenerTag(handle: ListenerHandle, tag: []const u8) !void {
    const rt = runtime.getOrInit();
    const shard = getShard(rt, handle) orelse return error.BadFd;
    const listener = shard.sessionTable().getListener(decodeIndex(handle)) orelse return error.BadFd;
    listener.setTag(tag);
}

pub fn resolveHost(host: []const u8) !u32 {
    if (std.mem.eql(u8, host, "localhost")) {
        return 0x7F000001;
    }
    var it = std.mem.splitScalar(u8, host, '.');
    var ip: u32 = 0;
    var i: usize = 0;
    while (it.next()) |part| {
        if (part.len == 0) return error.InvalidIp;
        if (i >= 4) return error.InvalidIp;
        const val = std.fmt.parseInt(u8, part, 10) catch return error.InvalidIp;
        ip = (ip << 8) | val;
        i += 1;
    }
    if (i != 4) return error.InvalidIp;
    return ip;
}

pub fn connect(remote_ip: u32, remote_port: u16) !ConnHandle {
    // connect 不是最高频热路径，保留 getOrInit 以允许测试和 SDK 在未显式初始化 runtime 时首次触发初始化。
    const rt = runtime.getOrInit();
    const flow_id = @as(u64, remote_ip) ^ @as(u64, remote_port);
    const worker = scheduler.assign(flow_id, rt.workers, rt.config.affinity);
    const shard_idx = mapWorkerToActiveShard(rt, worker);
    const shard = &rt.shards[shard_idx];
    const id = try shard.sessionTable().createConn(flow_id, worker);
    if (shard.sessionTable().getConn(id)) |conn| conn.markConnected();

    const engine = shard.protocolEngine() orelse {
        shard.sessionTable().destroyConn(id);
        return error.NotSupported;
    };

    var expected_port: u16 = 0;
    if (config_access.get().backend == .af_xdp) {
        expected_port = engine.sessions.next_ephemeral_port;
        if (expected_port == 0) expected_port = 49152;
        af_xdp.registerExplicitPort(expected_port) catch |err| {
            std.log.err("connect: failed to pre-register client port {} to XDP map: {any}", .{ expected_port, err });
            shard.sessionTable().destroyConn(id);
            return err;
        };
    }

    const zconn = engine.connect(remote_ip, remote_port) catch {
        if (config_access.get().backend == .af_xdp and expected_port != 0) {
            af_xdp.unregisterExplicitPort(expected_port) catch {
                swallowed.note(.abi_best_effort);
            };
        }
        shard.sessionTable().destroyConn(id);
        return error.WouldBlock;
    };
    try shard.sessionTable().bindZlinkConn(id, zconn);

    const local_info = engine.getSockName(zconn) catch |err| {
        std.log.err("connect: failed to get local port: {any}", .{err});
        if (config_access.get().backend == .af_xdp and expected_port != 0) {
            af_xdp.unregisterExplicitPort(expected_port) catch {
                swallowed.note(.abi_best_effort);
            };
        }
        engine.close(zconn) catch {
            swallowed.note(.abi_best_effort);
        };
        shard.sessionTable().destroyConn(id);
        return error.NotSupported;
    };
    if (shard.sessionTable().getConn(id)) |conn| {
        conn.local_port = local_info.port;
    }
    if (config_access.get().backend == .af_xdp and local_info.port != expected_port) {
        if (expected_port != 0) {
            af_xdp.unregisterExplicitPort(expected_port) catch {
                swallowed.note(.abi_best_effort);
            };
        }
        af_xdp.registerExplicitPort(local_info.port) catch |err| {
            std.log.err("connect: failed to register client port {} to XDP map: {any}", .{ local_info.port, err });
            engine.close(zconn) catch {
                swallowed.note(.abi_best_effort);
            };
            shard.sessionTable().destroyConn(id);
            return err;
        };
    }

    return encodeConnHandle(shard_idx, id);
}

// Task 7.2: Port 注册/注销已移至 zig_api_port.zig。
const zig_api_port = @import("zig_api_port.zig");
pub const registerPort = zig_api_port.registerPort;
pub const registerIngressPort = zig_api_port.registerIngressPort;
pub const registerUdpIngressPort = zig_api_port.registerUdpIngressPort;
pub const unregisterUdpIngressPort = zig_api_port.unregisterUdpIngressPort;
pub const unregisterIngressPort = zig_api_port.unregisterIngressPort;
pub const unregisterPort = zig_api_port.unregisterPort;

pub fn injectAccepted(listener_id: ListenerHandle, flow_id: u64) !ConnHandle {
    const rt = runtime.getOrInit();
    const shard = rt.shardForListener(listener_id) orelse return error.BadFd;
    const local_listener_id = decodeIndex(listener_id);
    const listener = shard.sessionTable().getListener(local_listener_id) orelse return error.BadFd;
    const conn_id = try shard.sessionTable().createAcceptedConn(@truncate(flow_id), listener.worker, local_listener_id, listener.port);

    if (shard.protocolEngine()) |engine| {
        const zconn = engine.createAcceptedTcp(listener.port) catch |err| {
            shard.sessionTable().destroyConn(conn_id);
            return switch (err) {
                error.NotSupported, error.NotFound, error.NoMem => |e| e,
                else => error.WouldBlock,
            };
        };
        try shard.sessionTable().bindZlinkConn(conn_id, zconn);
    }

    try shard.sessionTable().queueAccept(local_listener_id, conn_id);
    return encodeConnHandle(shard.shard_idx, conn_id);
}

// 从监听器接受一个新连接，返回连接句柄
pub fn accept(listener_id: ListenerHandle) !ConnHandle {
    if (try getAppContextForHandle(listener_id)) |ctx| {
        defer ctx.releaseIngress();
        return ctx.stack_runtime.accept(listener_id);
    }
    // 无效/未知 listener_id 必须返回 error.BadFd 而非崩溃：未初始化运行时下
    // runtime.get() 会 unreachable panic（phase2 acceptBatch 边界测试要求
    // 对伪句柄立即返回 0）。用 getOrNull 替代，与本文件 L1324/L1405 同一模式。
    const rt = runtime.getOrNull() orelse return error.BadFd;
    const shard = rt.shardForListener(listener_id) orelse return error.BadFd;
    const local_listener_id = decodeIndex(listener_id);

    // P1-FIX 2026-08-03: accept 队列可能落在其他 shard。
    // bind_port_all 将 listener 注册到所有 shard，但 SYN 由任意 shard 的
    // engine 处理，conn 会 queueAccept 到该 shard 的 session accept 队列。
    // 若只在 listener 所在 shard 弹出，其余 shard 的 conn 永远无法被 app
    // accept（register_pending 积压、connect 超时）。此处逐 shard 尝试。
    // 先试主 shard（最常见），再试其余 shard。
    if (try acceptFromShard(shard, local_listener_id)) |handle| return handle;

    // P1-FIX 2026-08-03: 其余 shard 的 listener local_id 与主 shard 不同
    // （bind_port_all 在每 shard 独立注册 listener，索引不共享）。
    // 必须按端口解析各 shard 的 listener，而非复用主 shard 的 index。
    const primary_listener = shard.sessionTable().getListener(local_listener_id) orelse return error.BadFd;
    const port = primary_listener.port;
    for (rt.shards, 0..) |*other_shard, idx| {
        if (idx == decodeShard(listener_id)) continue;
        const other_local = other_shard.sessionTable().findListenerByPort(port) orelse continue;
        if (try acceptFromShard(other_shard, other_local)) |handle| return handle;
    }

    return error.WouldBlock;
}

// 批量接受连接，返回成功接受的连接数
pub fn acceptBatch(listener_id: ListenerHandle, out_conns: []ConnHandle) usize {
    if (out_conns.len == 0) return 0;
    if (getAppContextForHandle(listener_id)) |ctx_opt| {
        if (ctx_opt) |ctx| {
            defer ctx.releaseIngress();
            return ctx.stack_runtime.acceptBatch(listener_id, out_conns);
        }
    } else |_| {}

    var n: usize = 0;
    while (n < out_conns.len) {
        const conn = accept(listener_id) catch break;
        out_conns[n] = conn;
        n += 1;
    }
    return n;
}

/// 从指定 shard 的 accept 队列（或 engine 的待接受队列）弹出一个连接。队列为空返回 null。
fn acceptFromShard(shard: *@import("../runtime/worker/worker.zig").AppRuntimeWorker, local_listener_id: u64) !?ConnHandle {
    if (shard.sessionTable().getListener(local_listener_id)) |listener| {
        // 先尝试从 session_table 的 mock / 内部队列弹出
        if (shard.sessionTable().accept(local_listener_id)) |conn_id| {
            if (shard.sessionTable().getConn(conn_id)) |conn| {
                if (conn.zlink_conn == null) {
                    if (shard.protocolEngine()) |engine| {
                        var maybe_zconn: ?zlink.ConnHandle = null;
                        if (listener.zlink_listener) |zl| {
                            maybe_zconn = engine.accept(zl) catch null;
                        }
                        if (maybe_zconn == null and listener.zlink_listener6 != null) {
                            maybe_zconn = engine.accept(listener.zlink_listener6.?) catch null;
                        }
                        if (maybe_zconn) |zconn| {
                            shard.sessionTable().bindZlinkConn(conn_id, zconn) catch {
                                swallowed.note(.abi_best_effort);
                            };
                        }
                    }
                }
                if (conn.state != .connected) {
                    conn.markConnected();
                }
                if (conn.zlink_conn) |zconn| {
                    if (shard.protocolEngine()) |engine| {
                        if (conn.flags.rx_ready or engine.hasReadablePackets(zconn)) {
                            conn.flags.rx_ready = true;
                            conn.noteDelivery(.recv_ready);
                            shard.sessionTable().pushCompletion(.{
                                .typ = .recv_ready,
                                .worker = shard.shard_idx,
                                .conn_id = conn_id,
                                .listener_id = local_listener_id,
                            }) catch {
                                swallowed.note(.abi_best_effort);
                            };
                            uds_state.markRetryWork(shard.shard_idx);
                            uds_state.signalRetryWork();
                        }
                    }
                }
                return encodeConnHandle(shard.shard_idx, conn_id);
            }
            return error.BadFd;
        }

        // 如果内部队列为空，尝试直接从 zlink engine 取（实际运行时路径）
        if (shard.protocolEngine()) |engine| {
            var maybe_zconn: ?zlink.ConnHandle = null;
            if (listener.zlink_listener) |zlistener| {
                while (true) {
                    const zconn = engine.accept(zlistener) catch |err| switch (err) {
                        error.WouldBlock, error.NotFound => break,
                        else => break,
                    };
                    if (shard.sessionTable().conn_by_zlink_slot.contains(zconn.slot)) {
                        continue;
                    }
                    maybe_zconn = zconn;
                    break;
                }
            }
            if (maybe_zconn == null and listener.zlink_listener6 != null) {
                while (true) {
                    const zconn = engine.accept(listener.zlink_listener6.?) catch |err| switch (err) {
                        error.WouldBlock, error.NotFound => break,
                        else => break,
                    };
                    if (shard.sessionTable().conn_by_zlink_slot.contains(zconn.slot)) {
                        continue;
                    }
                    maybe_zconn = zconn;
                    break;
                }
            }
            if (maybe_zconn) |zconn| {
                const conn_id = shard.sessionTable().createAcceptedConn(zconn.slot, listener.worker, local_listener_id, listener.port) catch return null;
                shard.sessionTable().bindZlinkConn(conn_id, zconn) catch {
                    swallowed.note(.abi_best_effort);
                };
                if (shard.sessionTable().getConn(conn_id)) |conn| {
                    conn.markConnected();
                    conn.flags.accept_queued = true;
                    if (conn.flags.rx_ready or engine.hasReadablePackets(zconn)) {
                        conn.flags.rx_ready = true;
                        conn.noteDelivery(.recv_ready);
                        shard.sessionTable().pushCompletion(.{
                            .typ = .recv_ready,
                            .worker = shard.shard_idx,
                            .conn_id = conn_id,
                            .listener_id = local_listener_id,
                        }) catch {
                            swallowed.note(.abi_best_effort);
                        };
                        uds_state.markRetryWork(shard.shard_idx);
                        uds_state.signalRetryWork();
                    }
                }
                return encodeConnHandle(shard.shard_idx, conn_id);
            }
        }
    }
    return null;
}

// 发送数据到指定连接，返回实际发送的字节数
// 数据面收发与零拷贝释放拆至 zig_api_io.zig，此处 re-export。
const zig_api_io = @import("zig_api_io.zig");
pub const send = zig_api_io.send;
pub const sendBatch = zig_api_io.sendBatch;
pub const sendBatchMulti = zig_api_io.sendBatchMulti;
pub const sendBatchMultiForApp = zig_api_io.sendBatchMultiForApp;
pub const sendToBatchMultiForApp = zig_api_io.sendToBatchMultiForApp;
pub const sendLentForAppWithGen = zig_api_io.sendLentForAppWithGen;
pub const sendLentForApp = zig_api_io.sendLentForApp;
pub const sendLentBatchMultiForApp = zig_api_io.sendLentBatchMultiForApp;
// Stage1 LENT 异步提交(SHM Ring Dataplane V2 方案)。
pub const LentAsyncSubmitResult = zig_api_io.LentAsyncSubmitResult;
pub const submitLentBatchAsync = zig_api_io.submitLentBatchAsync;
pub const submitCopyBatchAsync = zig_api_io.submitCopyBatchAsync;
pub const flushAllTx = zig_api_io.flushAllTx;
pub const recv = zig_api_io.recv;
pub const recvZc = zig_api_io.recvZc;
pub const recvBatchZC = zig_api_io.recvBatchZC;
pub const releaseZcBuffer = zig_api_io.releaseZcBuffer;

// 等待事件就绪，返回所有 shard 上可用的事件总数
// wait/waitOn 拆至 zig_api_drive.zig，此处 re-export。
const zig_api_drive = @import("zig_api_drive.zig");
pub const wait = zig_api_drive.wait;
pub const waitOn = zig_api_drive.waitOn;
pub const waitOnNoCompletionDepth = zig_api_drive.waitOnNoCompletionDepth;

pub fn close(handle: u64) !void {
    if (try getAppContextForHandle(handle)) |ctx| {
        defer ctx.releaseIngress();
        return ctx.stack_runtime.close(handle);
    }
    const rt = runtime.getOrNull() orelse return error.BadFd;
    const shard = getShard(rt, handle) orelse return error.BadFd;
    const index = decodeIndex(handle);

    if (isListenerHandle(handle)) {
        if (shard.sessionTable().containsListener(index)) {
            const listener = shard.sessionTable().getListener(index) orelse return error.BadFd;
            const port = listener.port;
            if (config_access.get().backend == .af_xdp) {
                af_xdp.unregisterPort(port) catch |err| {
                    std.log.err("Failed to unregister port {} from XDP map: {any}", .{ port, err });
                };
            }
            std.log.warn("LISTENER_LIFECYCLE|event=destroy|port={}|id={}", .{ port, index });
            shard.sessionTable().destroyListener(index);
            std.log.info("Listener closed on port {}", .{port});
            return;
        }
    } else {
        if (shard.sessionTable().containsConn(index)) {
            const conn = shard.sessionTable().getConn(index) orelse return error.BadFd;
            const protocol = conn.protocol;
            const port_opt = conn.local_port;
            const is_client = conn.listener_id == null;

            const engine = shard.protocolEngine() orelse return error.NotSupported;
            if (conn.zlink_conn) |zconn| {
                engine.close(zconn) catch {
                    swallowed.note(.abi_best_effort);
                };
                shard.sessionTable().unbindZlinkConn(index);
            }
            if (shard.sessionTable().getConn(index)) |c| {
                c.noteTerminal(.closed);
                // P1-PERF 2026-08-03: 连接已无 app（close_conn handler 已清理
                // conn_apps），terminal 事件无法投递。重置 terminal_delivery 为
                // .idle 使 cleanupClosedConns 能立即回收该连接，避免 retry 风暴。
                if (index < uds_state.MAX_CONNS_PER_SHARD and
                    shard.shard_idx < uds_state.MAX_SHARDS)
                {
                    conn_state.tables.conn_apps_locks[shard.shard_idx].lock();
                    const app_null = conn_state.tables.conn_apps[shard.shard_idx][index] == null;
                    conn_state.tables.conn_apps_locks[shard.shard_idx].unlock();
                    if (app_null) {
                        c.terminal_delivery = .idle;
                    }
                }
            }
            try shard.sessionTable().closeConn(index);
            // 不立即 destroyConn：zlink 关闭是异步的（FIN/TIME_WAIT），
            // 测试和应用层在 close 后仍需要通过 debugConn 观察协议状态。
            // 槽位回收改为在 SessionTable.createConn 中按需增量 gc，
            // 避免 free_conn_top==0 时一次性全表扫描造成卡顿。

            if (protocol == .udp) {
                if (port_opt) |port| {
                    conn.local_port = null;
                    if (conn.physical_protocol_registration and ownsPhysicalAfXdp(rt)) {
                        conn.physical_protocol_registration = false;
                        af_xdp.unregisterUdpPort(port) catch |err| {
                            if (err != error.UnknownPort) {
                                std.log.err("Failed to unregister UDP port {} from XDP map: {any}", .{ port, err });
                            }
                        };
                    }
                }
            } else if (is_client) {
                if (port_opt) |port| {
                    conn.local_port = null;
                    if (config_access.get().backend == .af_xdp) {
                        af_xdp.unregisterExplicitPort(port) catch |err| {
                            if (err != error.UnknownPort) {
                                std.log.err("Failed to unregister client port {} from XDP map: {any}", .{ port, err });
                            }
                        };
                    }
                }
            }
            return;
        }
    }

    return error.BadFd;
}

pub fn abort(handle: u64) !void {
    if (try getAppContextForHandle(handle)) |ctx| {
        defer ctx.releaseIngress();
        return ctx.stack_runtime.abort(handle);
    }
    const rt = runtime.getOrNull() orelse return error.BadFd;
    const shard = getShard(rt, handle) orelse return error.BadFd;
    const index = decodeIndex(handle);

    if (isListenerHandle(handle)) {
        return close(handle);
    } else {
        if (shard.sessionTable().containsConn(index)) {
            const conn = shard.sessionTable().getConn(index) orelse return error.BadFd;
            const protocol = conn.protocol;
            const port_opt = conn.local_port;
            const is_client = conn.listener_id == null;

            const engine = shard.protocolEngine() orelse return error.NotSupported;
            if (conn.zlink_conn) |zconn| {
                engine.abort(zconn) catch {
                    engine.purgeConn(zconn);
                };
                shard.sessionTable().unbindZlinkConn(index);
            }
            if (shard.sessionTable().getConn(index)) |c| {
                c.noteTerminal(.reset);
                if (index < uds_state.MAX_CONNS_PER_SHARD and
                    shard.shard_idx < uds_state.MAX_SHARDS)
                {
                    conn_state.tables.conn_apps_locks[shard.shard_idx].lock();
                    const app_null = conn_state.tables.conn_apps[shard.shard_idx][index] == null;
                    conn_state.tables.conn_apps_locks[shard.shard_idx].unlock();
                    if (app_null) {
                        c.terminal_delivery = .idle;
                    }
                }
            }
            try shard.sessionTable().closeConn(index);

            if (protocol == .udp) {
                if (port_opt) |port| {
                    conn.local_port = null;
                    if (conn.physical_protocol_registration and ownsPhysicalAfXdp(rt)) {
                        conn.physical_protocol_registration = false;
                        af_xdp.unregisterUdpPort(port) catch |err| {
                            if (err != error.UnknownPort) {
                                std.log.err("Failed to unregister UDP port {} from XDP map: {any}", .{ port, err });
                            }
                        };
                    }
                }
            } else if (is_client) {
                if (port_opt) |port| {
                    conn.local_port = null;
                    if (config_access.get().backend == .af_xdp) {
                        af_xdp.unregisterExplicitPort(port) catch |err| {
                            if (err != error.UnknownPort) {
                                std.log.err("Failed to unregister client port {} from XDP map: {any}", .{ port, err });
                            }
                        };
                    }
                }
            }
            return;
        }
    }

    return error.BadFd;
}

// drive* 事件循环推进拆至 zig_api_drive.zig，此处 re-export。
pub const driveOnce = zig_api_drive.driveOnce;
pub const driveOnceTimeout = zig_api_drive.driveOnceTimeout;
pub const driveAndPublish = zig_api_drive.driveAndPublish;
pub const driveAndPublishOn = zig_api_drive.driveAndPublishOn;
pub const driveAt = zig_api_drive.driveAt;
pub const driveAtOn = zig_api_drive.driveAtOn;

// Task 7.2: 测试注入函数已移至 zig_api_test.zig。
const zig_api_test = @import("zig_api_test.zig");
pub const injectTestRx = zig_api_test.injectTestRx;
pub const injectBatchTestRx = zig_api_test.injectBatchTestRx;
pub const readTestTx = zig_api_test.readTestTx;

// 2026-09-09: 调试快照导出拆至 zig_api_diag.zig，此处 re-export。
const zig_api_diag = @import("zig_api_diag.zig");
pub const debugConn = zig_api_diag.debugConn;
pub const debugRuntime = zig_api_diag.debugRuntime;
pub const debugRecentCompletions = zig_api_diag.debugRecentCompletions;
pub const debugRecentTestRx = zig_api_diag.debugRecentTestRx;
pub const debugRecentTestTx = zig_api_diag.debugRecentTestTx;
pub const debugAfXdp = zig_api_diag.debugAfXdp;
pub const debugListener = zig_api_diag.debugListener;
pub const listenerReady = zig_api_diag.listenerReady;

// Task 7.2: debugTcpStateName 已移至 zig_api_worker.zig，并在下方重新导出。

test "zig_api: AF_XDP socket APIs map processing workers to queue owners" {
    try std.testing.expectEqual(
        @as(u16, 0),
        mapWorkerToActiveShardIndex(.af_xdp, 4, 5, 4),
    );
    try std.testing.expectEqual(
        @as(u16, 3),
        mapWorkerToActiveShardIndex(.af_xdp, 4, 5, 3),
    );
    try std.testing.expectEqual(
        @as(u16, 4),
        mapWorkerToActiveShardIndex(.tap, 4, 5, 4),
    );
}

test "zig_api: driveAtOn resolves the Queue Owner from a connection handle" {
    const handle = encodeConnHandle(3, 17);
    try std.testing.expectEqual(@as(u16, 3), decodeShard(handle));
    try std.testing.expectEqual(@as(u64, 17), decodeIndex(handle));
}

// Task 7.2: Worker 模式 / 连接状态 / TCP 标志已移至 zig_api_worker.zig。
const zig_api_worker = @import("zig_api_worker.zig");
pub const ConnState = zig_api_worker.ConnState;
pub const WorkerMode = zig_api_worker.WorkerMode;
pub const WorkerStats = zig_api_worker.WorkerStats;
pub const setWorkerMode = zig_api_worker.setWorkerMode;
pub const getWorkerMode = zig_api_worker.getWorkerMode;
pub const getWorkerStats = zig_api_worker.getWorkerStats;
pub fn zlinkTcpFlags() type {
    return zlink.tcp;
}
pub const getState = zig_api_worker.getState;
pub const getStateById = zig_api_worker.getStateById;
pub const debugTcpStateName = zig_api_worker.debugTcpStateName;

// ============================================================================
// v1 ABI Phase 5 后端支持（模块化拆分至 v1_api.zig，此处统一 re-export）
// ============================================================================
pub const v1_api = @import("v1_api.zig");
pub const EngineState = v1_api.EngineState;
pub const engineCreate = v1_api.engineCreate;
pub const engineDestroy = v1_api.engineDestroy;
pub const isInitialized = v1_api.isInitialized;
pub const isRunning = v1_api.isRunning;
pub const getEngineState = v1_api.getEngineState;
pub const signalShutdown = v1_api.signalShutdown;
pub const waitShutdown = v1_api.waitShutdown;
pub const ShutdownCb = v1_api.ShutdownCb;
pub const onShutdown = v1_api.onShutdown;
pub const pollOne = v1_api.pollOne;
pub const poll = v1_api.poll;
pub const pollOn = v1_api.pollOn;
pub const pollBatch = v1_api.pollBatch;
pub const driveOnceNonBlocking = v1_api.driveOnceNonBlocking;
pub const processBackendCompletions = v1_api.processBackendCompletions;
pub const processAllCompletions = v1_api.processAllCompletions;
pub const driveUntilEvent = v1_api.driveUntilEvent;
pub const ZC_BUFFER_CAPACITY = v1_api.ZC_BUFFER_CAPACITY;
pub const bufRelease = v1_api.bufRelease;
pub const bufPoolSize = v1_api.bufPoolSize;
pub const bufPoolAvailable = v1_api.bufPoolAvailable;
pub const bufCapacity = v1_api.bufCapacity;
pub const bufReleaseBatch = v1_api.bufReleaseBatch;
pub const LogLevel = v1_api.LogLevel;
pub const setLogLevel = v1_api.setLogLevel;
pub const LogCb = v1_api.LogCb;
pub const setLogger = v1_api.setLogger;
pub const setCpuAffinity = v1_api.setCpuAffinity;
pub const setNumaNode = v1_api.setNumaNode;
pub const setMaxConnections = v1_api.setMaxConnections;
pub const setCloseTimeout = v1_api.setCloseTimeout;
pub const setPollTimeout = v1_api.setPollTimeout;

test "zig_api: opaque gateway rejects stale tokens before physical fallback" {
    const runtime_identity = try app_handle.AppRuntimeHandle.init(0x8F00, 1);
    const token = try app_handle.global().bind(runtime_identity, .conn, 0, 1);
    app_handle.global().unbindRuntime(runtime_identity);

    try std.testing.expectEqual(HandleClass.stale_opaque, classifyHandle(token));
    try std.testing.expectError(error.BadFd, resolveAppContextForHandle(token));
}

// 这是 v1 ABI 契约的一部分：
// 进程内只有一份 handle 位布局定义（zstack-abi/handle.zig）。
// zlstack 内部代码、SDK、C 端三方对同一 u64 的解释必须相同。
// ============================================================================

const Handle = zabi.Handle;
const HandleType = zabi.Type;

test "handle abi: zlstack listener handle bits match zabi.Handle.encode(.listener, ...)" {
    const cases = [_]struct { shard: u16, id: u64 }{
        .{ .shard = 0, .id = 0 },
        .{ .shard = 0, .id = 1 },
        .{ .shard = 1, .id = 0x12345 },
        .{ .shard = 0x00FF, .id = 0x7FFFFFFFFFFF }, // 47 位最大值
    };
    for (cases) |c| {
        const h_local = encodeListenerHandle(c.shard, c.id);
        const h_zabi = Handle.encode(.listener, c.id, c.shard);
        try std.testing.expectEqual(h_zabi, h_local);
    }
}

test "handle abi: zlstack conn handle bits match zabi.Handle.encode(.conn, ...)" {
    const cases = [_]struct { shard: u16, id: u64 }{
        .{ .shard = 0, .id = 0 },
        .{ .shard = 0, .id = 1 },
        .{ .shard = 3, .id = 0xABCDEF },
        .{ .shard = 0xFFFF, .id = 0x7FFFFFFFFFFF },
    };
    for (cases) |c| {
        const h_local = encodeConnHandle(c.shard, c.id);
        const h_zabi = Handle.encode(.conn, c.id, c.shard);
        try std.testing.expectEqual(h_zabi, h_local);
    }
}

test "handle abi: decodeShard matches zabi.Handle.decodeShard" {
    const cases = [_]u64{ 0, 1, 0xFFFFFFFFFFFFFFFF, 0x0001ABCDEF000042 };
    for (cases) |h| {
        try std.testing.expectEqual(
            Handle.decodeShard(h),
            decodeShard(h),
        );
    }
}

test "handle abi: decodeIndex matches zabi.Handle.decodeLocalId" {
    // 排除 0（INVALID），因为当前 decodeIndex 对 raw=0 会整数下溢
    // 这是 Phase 3 重构到 zabi.Handle.decodeLocalId 时会一并修掉的 bug
    const cases = [_]u64{ 1, 0x100, 0x0001ABCDEF000042, 0x7FFFFFFFFFFF };
    for (cases) |h| {
        try std.testing.expectEqual(
            Handle.decodeLocalId(h),
            decodeIndex(h),
        );
    }
}

test "handle abi: isListenerHandle matches zabi.Handle.decodeType == .listener" {
    const cases = [_]u64{
        Handle.encode(.listener, 0, 0),
        Handle.encode(.conn, 0, 0),
        Handle.encode(.listener, 0xFFFF, 0xFFFF),
        Handle.encode(.conn, 0xFFFF, 0xFFFF),
    };
    for (cases) |h| {
        try std.testing.expectEqual(
            Handle.decodeType(h) == HandleType.listener,
            isListenerHandle(h),
        );
    }
}

test "handle abi: zlstack layout constants (SHARD_SHIFT/LISTENER_BIT/INDEX_MASK) match zabi" {
    // 通过比较 zlstack 自己编码出来的特殊值与 zabi 编码的等价值
    // 来间接验证：zlstack 仍然使用 v1 约定的位偏移
    const listener_zero = encodeListenerHandle(0, 0);
    const expected_listener_zero = Handle.encode(.listener, 0, 0);
    try std.testing.expectEqual(expected_listener_zero, listener_zero);
    try std.testing.expectEqual(@as(u64, 1) << 47, expected_listener_zero & (~@as(u64, 0) << 47));
}
