//! daemon 启动引导：后端、分片、拓扑与共享缓存初始化。
const std = @import("std");
const config_mod = @import("../../config.zig");
const worker_mod = @import("../worker/worker.zig");
const runtime = @import("runtime.zig");
const backend_trait = @import("../../backend/trait.zig");
const backend_select = @import("../../backend/select.zig");
const obs_stats = @import("../../observability/stats.zig");
const sampler_mod = @import("../../observability/sampler.zig");
const control_plane_io_group_mod = @import("../../controlplane/control_plane_io_group.zig");

/// daemon 级 ServerContext 唯一实例：收敛原本分散的 g_runtime / g_runtime_ready /
/// init_lock / g_control_plane_io_group 四个模块级全局（2026-12-20，4→1）。
const server_context_mod = @import("server_context.zig");
var g_server_context: server_context_mod.ServerContext = .{};

/// 进程级 ServerContext 访问入口：非 core 层模块经此读取上下文状态，
/// 不再直读 config.global。未注入配置时 config() 回退到 config.global。
pub fn serverContext() *server_context_mod.ServerContext {
    return &g_server_context;
}

/// 读取生效配置快照（等价 serverContext().config()，便于调用点简洁）。
pub fn config() *const config_mod.Config {
    return g_server_context.config();
}

/// 可变配置指针（仅测试/临时探测路径使用）。
pub fn configMut() *config_mod.Config {
    return g_server_context.configMut();
}
const mgmt_api = @import("../../observability/mgmt_api.zig");
const trace_mod = @import("../../observability/trace.zig");
const common_log = @import("../../common/log.zig");
const arp_preload = @import("arp_preload.zig");
const session_mod = @import("../../core/session.zig");
const zabi = @import("zlstack_abi");
const tap_backend = @import("../../backend/tap.zig");
const af_xdp_backend = @import("../../backend/af_xdp.zig");
const zlink = @import("zlink");
const os_compat = @import("../../common/os_compat.zig");
const worker_pool = @import("../worker/worker_pool.zig");
const topology_mod = @import("./topology.zig");
const runtime_registry_mod = @import("./runtime_registry.zig");
const runtime_pool_mod = @import("./runtime_pool.zig");
const AdaptiveMonitor = @import("./adaptive_monitor.zig").AdaptiveMonitor;
const shared_net_cache_mod = @import("../../shared/net_cache.zig");
const shared_flow_cache_mod = @import("../../shared/flow_cache.zig");
const shared_session_table_mod = @import("../../shared/session_table.zig");
const bpf_mod = @import("../../backend/af_xdp/bpf.zig");
const output_sink_compat = @import("../datapath/output_sink_compat.zig");
const output_sink = @import("../datapath/output_sink.zig");
const observability = @import("../observability/observability.zig");
const ingress_router_mod = @import("../datapath/ingress_router.zig");
const detached_tx_ledger = @import("../../io/detached_tx_ledger.zig");
const detached_reclaim = @import("../datapath/detached_reclaim_directory.zig");
const swallowed = @import("../../common/swallowed.zig");

fn toBackendKind(kind: config_mod.BackendKind) backend_trait.BackendKind {
    return switch (kind) {
        .tap => .tap,
        .af_xdp => .af_xdp,
        .dpdk => .dpdk,
    };
}

pub fn refreshDiag() void {
    if (getOrNull()) |rt| observability.emitDiagLine(rt);
}

fn logRuntimeSummary(stage: []const u8, rt: *const runtime.StackRuntime) void {
    const bs = rt.backend.stats();
    var total_conns: usize = 0;
    var total_listeners: usize = 0;
    for (rt.shards) |*shard| {
        total_conns += shard.sessionTable().conn_in_use.count();
        total_listeners += shard.sessionTable().listener_in_use.count();
    }
    std.log.info("ZLSTACK|stage={s}|backend={s}|workers={d}|shards={d}|conn={d}|listener={d}|tx_pkts={d}|rx_pkts={d}", .{
        stage, @tagName(rt.active_backend), rt.workers.len, rt.shards.len, total_conns, total_listeners, bs.tx_pkts, bs.rx_pkts,
    });
}

fn startRuntimeServices(rt: *const runtime.StackRuntime, cfg: config_mod.Config) void {
    output_sink.setAppDescriptorOutputEnabled(cfg.app_descriptor_output);
    if (cfg.app_descriptor_output) {
        std.log.info("app_descriptor_output enabled for process-local consumers; retaining SHM compatibility path", .{});
    }
    logRuntimeSummary("init", rt);
    g_server_context.runtime = rt.*;
    g_server_context.runtime.?.tx_output_context.backend = &g_server_context.runtime.?.backend;
    g_server_context.runtime.?.tx_output_context.cfg = g_server_context.config();
    g_server_context.runtime.?.tx_output_sink = output_sink_compat.TxOutputSink.default(&g_server_context.runtime.?.tx_output_context);
    g_server_context.runtime.?.completion_sink = output_sink_compat.CompletionSink.default(&g_server_context.runtime.?.tx_output_context);
    observability.emitDiagLine(&g_server_context.runtime.?);
    g_server_context.runtime_ready.store(true, .release);
    std.log.info("getOrInit: ServerContext.runtime published", .{});

    // 单元/集成运行时在演练数据面生命周期时，不得绑定或删除
    // 实际守护进程已配置的管理套接字。
    if (!@import("builtin").is_test) {
        mgmt_api.start() catch |err| {
            std.log.err("Failed to start management interface: {any}", .{err});
        };
    }

    trace_mod.start() catch |err| {
        std.log.err("Failed to start trace reader: {any}", .{err});
    };

    {
        // 控制面 Io.Group 承载采样与低频维护任务，废除专用采样
        // 线程 + 10ms nanosleep 忙等。worker 池常驻 2 线程，deinit 统一取消。
        g_server_context.control_plane_io_group = control_plane_io_group_mod.ControlPlaneIoGroup.init(std.heap.page_allocator);
        const sampler = sampler_mod.getSampler();
        sampler.setCallback(&g_server_context.runtime.?, observability.statsCallback);
        sampler.startOnIoGroup(&g_server_context.control_plane_io_group.?, cfg.control_plane_tick_us) catch |err| {
            std.log.warn("sampler Io.Group periodic task failed to start: {any}", .{err});
        };
        // 控制面低频维护任务：Stale Runtime 检测/恢复。恢复引擎在测试/空闲
        // runtime 上可能误伤（心跳只在驱动循环更新，空闲 runtime 呈现 stale），
        // 因此默认关闭，仅由运维显式开启（生产 wedged 检测场景）。
        if (std.c.getenv("ZLSTACK_STALE_RUNTIME_RECOVERY")) |value| {
            const on = std.mem.eql(u8, std.mem.span(value), "1") or std.ascii.eqlIgnoreCase(std.mem.span(value), "true");
            if (on) {
                g_server_context.control_plane_io_group.?.spawnPeriodic(
                    std.time.us_per_s,
                    &g_server_context.runtime.?,
                    controlPlaneStaleRuntimeTick,
                ) catch |err| {
                    std.log.warn("control plane stale-runtime tick failed to start: {any}", .{err});
                };
            }
        }
    }

    setupCrashHandlers();
}

pub inline fn get() *runtime.StackRuntime {
    // 防 panic：访问器没有错误通道；调用方必须先 init() 再使用。
    return getOrNull() orelse @panic("bootstrap: StackRuntime not initialized (call init() first)");
}

pub inline fn getOrNull() ?*runtime.StackRuntime {
    if (!g_server_context.runtime_ready.load(.acquire)) return null;
    return &g_server_context.runtime.?;
}

// ============================================================================
// 由 getOrInit() 抽取的初始化阶段段（启动冷路径，纯搬移；各函数 doc 注明出处）。
// ============================================================================

/// 由 getOrInit 抽取：选择并初始化后端；契约失败 exit(1)。
fn bootInitBackend(cfg: config_mod.Config) backend_trait.BackendOps {
    const selected_kind = cfg.backend;
    // fail-closed：配置请求的后端必须已编入当前二进制，禁止落到底层空实现后静默收不到包。
    if (!backend_select.isCompiledIn(selected_kind)) {
        std.log.err("CONTRACT: backend '{s}' requested by config but not compiled into this binary; rebuild with -Dbackend={s}. Exiting.", .{ @tagName(selected_kind), @tagName(selected_kind) });
        if (!@import("builtin").is_test) std.process.exit(1);
    }
    var backend = backend_select.select(selected_kind);
    backend.init() catch |err| {
        observability.emitBackendInitFailureDiag(cfg.diag_path, @tagName(selected_kind), err);
        std.log.err("CONTRACT: backend '{s}' init failed: {any}. Exiting.", .{ @tagName(selected_kind), err });
        std.process.exit(1);
    };
    // B3：启动冷路径一次性记录后端只读能力姿态（构建支持/运行启用），不改变初始化契约。
    const caps = backend_select.capabilitiesOf(backend);
    std.log.info("backend '{s}' capabilities: contiguous_frame={}/{} checksum_offload={}/{} external_memory={}/{} completion={s}", .{
        @tagName(selected_kind),
        caps.contiguous_frame.build_supported,
        caps.contiguous_frame.runtime_enabled,
        caps.checksum_offload.build_supported,
        caps.checksum_offload.runtime_enabled,
        caps.external_memory.build_supported,
        caps.external_memory.runtime_enabled,
        @tagName(caps.completion),
    });
    return backend;
}

/// 由 getOrInit 抽取：分配 WorkerShard、映射物理队列并绑定。
fn bootAllocWorkerShards(alloc: std.mem.Allocator, cfg: config_mod.Config, effective_workers: u16) []worker_mod.WorkerShard {
    const workers = alloc.alignedAlloc(worker_mod.WorkerShard, std.mem.Alignment.fromByteUnits(@alignOf(worker_mod.WorkerShard)), effective_workers) catch |err| {
        std.log.err("getOrInit: failed to allocate worker shards: {}", .{err});
        std.process.exit(1);
    };
    for (workers, 0..) |*w, i| {
        const physical_queue = switch (cfg.backend) {
            .af_xdp => if (i < cfg.af_xdp_queue_count) cfg.af_xdp_queue + @as(u32, @intCast(i)) else @as(u32, @intCast(i)),
            .dpdk => if (i < cfg.dpdk_queue_count) @as(u32, @intCast(i)) else 0,
            else => @as(u32, @intCast(i)),
        };
        w.* = .{ .id = @intCast(i), .queue_id = physical_queue };
    }
    worker_mod.bindWorkerToQueue(workers);
    return workers;
}

/// 由 getOrInit 抽取：分配并逐 shard 初始化 AppRuntimeWorker（含引擎、IO worker 判定）。
fn bootInitQueueShards(
    alloc: std.mem.Allocator,
    cfg: config_mod.Config,
    effective_workers: u16,
    runtime_pool: *runtime_pool_mod.RuntimePool,
    detached_registry: *detached_tx_ledger.DetachedTxLedger,
    detached_reclaim_directory: *detached_reclaim.DetachedReclaimDirectory,
) []worker_mod.AppRuntimeWorker {
    const shards = alloc.alignedAlloc(worker_mod.AppRuntimeWorker, std.mem.Alignment.fromByteUnits(@alignOf(worker_mod.AppRuntimeWorker)), effective_workers) catch |err| {
        std.log.err("getOrInit: failed to allocate queue local shards: {}", .{err});
        std.process.exit(1);
    };
    for (shards, 0..) |*shard, i| {
        std.log.info("getOrInit: initializing shard {d}...", .{i});
        const context = runtime_pool.get(i) orelse {
            std.log.err("getOrInit: missing RuntimeContext for shard {d}", .{i});
            std.process.exit(1);
        };
        const physical_queue = if (cfg.backend == .af_xdp and i < cfg.af_xdp_queue_count)
            cfg.af_xdp_queue + @as(u32, @intCast(i))
        else
            @as(u32, @intCast(i));
        shard.initWithContextDetachedRegistryAndReclaimDirectory(
            alloc,
            physical_queue,
            @intCast(i),
            context,
            detached_registry,
            detached_reclaim_directory,
            &cfg,
        ) catch |err| {
            std.log.err("getOrInit: failed to initialize shard {d}: {}", .{ i, err });
            std.process.exit(1);
        };
        shard.shard_idx = @intCast(i);
        if (shard.queue_runtime) |queue_runtime| {
            queue_runtime.initDistributor(alloc, effective_workers) catch |err| {
                std.log.err("getOrInit: failed to init SpmcDistributor for shard {d}: {}", .{ i, err });
                std.process.exit(1);
            };
        }
        shard.is_io_worker = switch (cfg.backend) {
            .af_xdp => i < cfg.af_xdp_queue_count,
            .dpdk => i < cfg.dpdk_queue_count,
            else => true,
        };
        const skip_engine = !shard.is_io_worker;
        if (!skip_engine) {
            _ = shard.initEngine(alloc, cfg);
        }
    }
    return shards;
}

/// 由 getOrInit 抽取：收集全部 shard 的协议引擎（all_engines + first_engine）。
fn bootCollectEngines(alloc: std.mem.Allocator, shards: []worker_mod.AppRuntimeWorker) struct { engines: []*zlink.Engine, first: ?*zlink.Engine } {
    var active_engine_count: usize = 0;
    for (shards) |*shard| {
        if (shard.protocolEngine() != null) active_engine_count += 1;
    }

    const all_engines = alloc.alloc(*zlink.Engine, active_engine_count) catch |err| {
        std.log.err("getOrInit: OOM for all_engines: {any}", .{err});
        std.process.exit(1);
    };
    var engine_idx: usize = 0;
    for (shards) |*shard| {
        if (shard.protocolEngine()) |engine| {
            all_engines[engine_idx] = engine;
            engine_idx += 1;
        }
    }
    std.log.info("getOrInit: shards initialized with {d} engines", .{active_engine_count});

    var first_engine: ?*zlink.Engine = null;
    for (shards) |*shard| {
        if (shard.protocolEngine()) |engine| {
            first_engine = engine;
            break;
        }
    }
    return .{ .engines = all_engines, .first = first_engine };
}

/// 由 getOrInit 抽取：RuntimeRegistry 全量注册/启动/能力发布与身份同步。
fn bootRegisterRuntimes(
    cfg: config_mod.Config,
    effective_workers: u16,
    shards: []worker_mod.AppRuntimeWorker,
    runtime_pool: *runtime_pool_mod.RuntimePool,
    runtime_registry: *runtime_registry_mod.RuntimeRegistry,
) void {
    for (0..effective_workers) |shard_idx| {
        const runtime_id: u16 = @intCast(shard_idx);
        _ = runtime_registry.register(runtime_id) catch |err| {
            std.log.err("getOrInit: failed to register runtime {}: {}", .{ runtime_id, err });
            std.process.exit(1);
        };
        if (shard_idx < cfg.af_xdp_queue_count) {
            const physical_queue = cfg.af_xdp_queue + @as(u32, @intCast(shard_idx));
            runtime_registry.bindQueue(runtime_id, @intCast(physical_queue)) catch |err| {
                std.log.err("getOrInit: failed to bind queue {}: {}", .{ shard_idx, err });
                std.process.exit(1);
            };
        }
        runtime_registry.start(runtime_id) catch |err| {
            std.log.err("getOrInit: failed to start runtime {}: {}", .{ runtime_id, err });
            std.process.exit(1);
        };
        const context = runtime_pool.get(runtime_id) orelse {
            std.log.err("getOrInit: missing RuntimeContext for runtime {d}", .{runtime_id});
            std.process.exit(1);
        };
        {
            // 链接热行 running 状态镜像：registry 状态迁移经 publishState 同步写入。
            const entry = runtime_registry.get(runtime_id).?;
            context.exec_hot.runtime_entry_cache = entry;
            context.exec_hot.running_state_mirror.store(@intFromEnum(entry.state), .release);
            entry.state_mirror = &context.exec_hot.running_state_mirror;
        }
        context.setGeneration(runtime_registry.get(runtime_id).?.generation) catch |err| {
            std.log.err("getOrInit: failed to synchronize runtime {} identity: {}", .{ runtime_id, err });
            std.process.exit(1);
        };
        const shard = &shards[shard_idx];
        const handoff_ready = shard.queue_runtime != null and
            shard.protocolEngine() != null and context.isReady() and
            context.descriptorLane() != null;
        runtime_registry.publishCapabilities(runtime_id, handoff_ready, handoff_ready, handoff_ready) catch |err| {
            std.log.err("getOrInit: failed to publish runtime {} capabilities: {}", .{ runtime_id, err });
            std.process.exit(1);
        };
    }
}

/// 由 getOrInit 抽取：many_to_many/adaptive 模式下初始化 Topology（其余模式为 null）。
fn bootInitTopology(alloc: std.mem.Allocator, cfg: config_mod.Config, effective_queue_count: u32) ?topology_mod.Topology {
    const worker_mode = cfg.worker_mode;
    var topology: ?topology_mod.Topology = null;

    if (worker_mode == .many_to_many or worker_mode == .adaptive) {
        // 推导 processing worker 数时必须排除 App 预留 shard：max_apps 是
        // 给 App Runtime 的投影区间，不是处理分片。
        const io_shard_count = cfg.ioWorkerShardCount();
        const proc_count = if (cfg.processing_workers > 0)
            cfg.processing_workers
        else if (io_shard_count > effective_queue_count)
            @as(u16, @intCast(io_shard_count - effective_queue_count))
        else
            @as(u16, @intCast(io_shard_count));
        topology = topology_mod.Topology.init(alloc, effective_queue_count, proc_count) catch |err| {
            std.log.err("getOrInit: failed to init topology: {}", .{err});
            std.process.exit(1);
        };
        std.log.warn("getOrInit: topology initialized with mode={s} queue_count={} processing_workers={}", .{ @tagName(topology.?.mode), effective_queue_count, proc_count });
    } else {
        std.log.warn("getOrInit: worker_mode={s} — topology not initialized (XSK map registration skipped, system may be degraded)", .{@tagName(worker_mode)});
    }
    return topology;
}

/// 由 getOrInit 抽取：TOPOLOGY 汇总日志与一致性告警。
fn bootLogTopologySummary(cfg: config_mod.Config, topology: ?topology_mod.Topology, effective_queue_count: u32, effective_workers: u16) void {
    const worker_mode = cfg.worker_mode;
    const topo_initialized = topology != null;
    const topo_mode = if (topology) |t| @tagName(t.mode) else "N/A";
    std.log.warn("========== TOPOLOGY ==========", .{});
    std.log.warn("worker_mode=requested : {s}", .{@tagName(worker_mode)});
    std.log.warn("worker_mode=effective : {s}", .{@tagName(worker_mode)});
    std.log.warn("queue_count           : {d}", .{effective_queue_count});
    std.log.warn("shard_count           : {d}", .{effective_workers});
    std.log.warn("processing_workers    : {d}", .{cfg.processing_workers});
    std.log.warn("topology_initialized  : {s}", .{if (topo_initialized) "true" else "false"});
    std.log.warn("topology_mode         : {s}", .{topo_mode});
    std.log.warn("xsk_registered        : deferred (per-queue, after bind)", .{});
    std.log.warn("==============================", .{});

    if (worker_mode == .many_to_many or worker_mode == .adaptive) {
        if (!topo_initialized) {
            std.log.err("CONSISTENCY: worker_mode={s} but topology is null — XSK map will not be registered, AF_XDP RX will not function", .{@tagName(worker_mode)});
        } else {
            std.log.warn("CONSISTENCY: worker_mode={s} topology={s} — OK", .{ @tagName(worker_mode), topo_mode });
        }
    }
}

/// bootInitSharedCaches 汇总的三张共享缓存（由 getOrInit 抽取）。
const SharedCaches = struct {
    shared_net_cache: ?*shared_net_cache_mod.SharedNetCache = null,
    shared_flow_cache: ?*shared_flow_cache_mod.SharedFlowCache = null,
    shared_session_table: ?*shared_session_table_mod.SharedSessionTable = null,
};

/// 由 getOrInit 抽取：初始化三张共享缓存并挂接各 shard 钩子。
fn bootInitSharedCaches(
    alloc: std.mem.Allocator,
    cfg: config_mod.Config,
    shards: []worker_mod.AppRuntimeWorker,
    all_engines: []*zlink.Engine,
    first_engine: ?*zlink.Engine,
) SharedCaches {
    const shared_net_cache: ?*shared_net_cache_mod.SharedNetCache = if (cfg.shared_net_cache and first_engine != null) blk: {
        const primary_engine = first_engine.?;
        break :blk shared_net_cache_mod.SharedNetCache.init(alloc, primary_engine.getArpCache().*, primary_engine.getNdpCache().*, primary_engine.routes.*) catch |err| {
            std.log.err("getOrInit: failed to init SharedNetCache: {any}", .{err});
            break :blk null;
        };
    } else null;

    const shared_flow_cache: ?*shared_flow_cache_mod.SharedFlowCache = if (cfg.shared_flow_cache) blk: {
        break :blk shared_flow_cache_mod.SharedFlowCache.init(alloc, cfg.max_tcp_conn, cfg.max_udp_sessions) catch |err| {
            std.log.err("getOrInit: failed to init SharedFlowCache: {any}", .{err});
            break :blk null;
        };
    } else null;

    const shared_session_table: ?*shared_session_table_mod.SharedSessionTable = if (cfg.shared_session_table) blk: {
        const shard_tables = alloc.alloc(*session_mod.SessionTable, shards.len) catch |err| {
            std.log.err("getOrInit: OOM for SharedSessionTable shard_tables: {any}", .{err});
            break :blk null;
        };
        for (0..shards.len) |i| {
            shard_tables[i] = shards[i].sessionTable();
        }
        break :blk shared_session_table_mod.SharedSessionTable.init(alloc, shard_tables) catch |err| {
            std.log.err("getOrInit: failed to init SharedSessionTable: {any}", .{err});
            alloc.free(shard_tables);
            break :blk null;
        };
    } else null;

    if (shared_net_cache) |net_cache| {
        for (shards) |*shard| {
            shard.shared_net_cache = net_cache;
            shard.refreshSharedHooks();
        }
    }
    if (shared_flow_cache) |flow_cache| {
        for (shards) |*shard| {
            shard.shared_flow_cache = flow_cache;
            shard.flow_lookup_ctx = .{ .cache = flow_cache };
            shard.refreshSharedHooks();
        }
    }
    if (shared_session_table) |session_table| {
        for (shards, 0..) |*shard, i| {
            shard.shared_session_table = session_table;
            shard.session_lookup_ctx = .{ .engines = all_engines, .shard_idx = @intCast(i) };
            shard.refreshSharedHooks();
        }
    }

    return .{
        .shared_net_cache = shared_net_cache,
        .shared_flow_cache = shared_flow_cache,
        .shared_session_table = shared_session_table,
    };
}

/// 热路径入口：已初始化时内联完成一次 acquire 加载并返回（避免每个
/// waitOn/forwardShmTraffic 调用的函数调用开销）；冷启动初始化拆到
/// getOrInitSlow，避免把大函数内联进所有调用点。
pub inline fn getOrInit() *runtime.StackRuntime {
    if (getOrNull()) |rt| return rt;
    return getOrInitSlow();
}

fn getOrInitSlow() *runtime.StackRuntime {
    std.log.info("getOrInit: waiting for lock...", .{});
    while (g_server_context.init_lock.cmpxchgWeak(false, true, .acquire, .monotonic) != null) {
        _ = std.os.linux.nanosleep(&.{ .sec = 0, .nsec = 1 * 1000 * 1000 }, null);
        if (getOrNull()) |rt| return rt;
    }
    defer g_server_context.init_lock.store(false, .release);

    if (getOrNull()) |rt| return rt;
    std.log.info("getOrInit: starting initialization...", .{});

    trace_mod.initShm();

    {
        const alloc = std.heap.c_allocator;
        var cfg = config_mod.load(alloc);
        // 阶段 2：ServerContext 持有生效配置快照指针，bootstrap 域经 context 读取配置。
        g_server_context.installConfig(&config_mod.global);
        if (cfg.workers == 0) cfg.workers = 1;
        common_log.init();
        common_log.setLevel(if (cfg.debug) .debug else .info);

        const selected_kind = cfg.backend;
        const backend = bootInitBackend(cfg);

        const effective_queue_count: u32 = switch (cfg.backend) {
            .af_xdp => cfg.af_xdp_queue_count,
            .dpdk => cfg.dpdk_queue_count,
            else => 1,
        };
        const queue_base = cfg.af_xdp_queue;
        if (cfg.backend == .af_xdp) {
            if (cfg.af_xdp_queue_count == 0 or queue_base >= 64 or cfg.af_xdp_queue_count > 64 - queue_base) {
                std.log.err("getOrInit: invalid AF_XDP queue range base={} count={}", .{ queue_base, cfg.af_xdp_queue_count });
                std.process.exit(1);
            }
        }

        // App shard 预留数可配置（默认 4），上限与 UDS MAX_APPS 对齐。
        const max_apps = config_mod.clampMaxApps(cfg.max_apps);
        const effective_workers: u16 = cfg.ioWorkerShardCount() +| max_apps;

        const workers = bootAllocWorkerShards(alloc, cfg, effective_workers);

        std.log.info("getOrInit: initializing {d} shards (max_apps={d})...", .{ effective_workers, max_apps });
        var runtime_pool = runtime_pool_mod.RuntimePool.init(alloc, effective_workers) catch |err| {
            std.log.err("getOrInit: failed to initialize RuntimePool: {}", .{err});
            std.process.exit(1);
        };
        const detached_registry = alloc.create(detached_tx_ledger.DetachedTxLedger) catch |err| {
            std.log.err("getOrInit: failed to allocate detached TX registry: {}", .{err});
            std.process.exit(1);
        };
        errdefer alloc.destroy(detached_registry);
        detached_registry.* = detached_tx_ledger.DetachedTxLedger.init(
            alloc,
            @as(usize, effective_workers) * 1024,
        ) catch |err| {
            std.log.err("getOrInit: failed to initialize detached TX registry: {}", .{err});
            std.process.exit(1);
        };
        const detached_reclaim_directory = alloc.create(detached_reclaim.DetachedReclaimDirectory) catch |err| {
            std.log.err("getOrInit: failed to allocate detached reclaim directory: {}", .{err});
            std.process.exit(1);
        };
        errdefer alloc.destroy(detached_reclaim_directory);
        detached_reclaim_directory.* = detached_reclaim.DetachedReclaimDirectory.init(
            alloc,
            @as(usize, effective_workers) * 1024,
        ) catch |err| {
            std.log.err("getOrInit: failed to initialize detached reclaim directory: {}", .{err});
            std.process.exit(1);
        };
        const shards = bootInitQueueShards(alloc, cfg, effective_workers, &runtime_pool, detached_registry, detached_reclaim_directory);

        const engines = bootCollectEngines(alloc, shards);
        const all_engines = engines.engines;
        const first_engine = engines.first;

        if (first_engine) |engine| {
            std.log.info("arp_preload: invoking preloadFromKernel", .{});
            arp_preload.preloadFromKernel(engine, arp_preload.boundInterface(cfg));
        } else {
            std.log.warn("arp_preload: skipped (engine is null)", .{});
        }

        var runtime_registry = runtime_registry_mod.RuntimeRegistry.init(alloc, effective_workers) catch |err| {
            std.log.err("getOrInit: failed to initialize RuntimeRegistry: {}", .{err});
            std.process.exit(1);
        };
        bootRegisterRuntimes(cfg, effective_workers, shards, &runtime_pool, &runtime_registry);

        const worker_mode = cfg.worker_mode;
        const rx_workers: []worker_pool.RxWorker = &.{};
        const processing_workers: []worker_pool.ProcessingWorker = &.{};
        const topology = bootInitTopology(alloc, cfg, effective_queue_count);

        bootLogTopologySummary(cfg, topology, effective_queue_count, effective_workers);

        const caches = bootInitSharedCaches(alloc, cfg, shards, all_engines, first_engine);

        const ingress_router = ingress_router_mod.IngressRouter.initWithCapacities(alloc, cfg.flow_table_capacity, cfg.listener_table_capacity) catch |err| {
            std.log.err("getOrInit: failed to initialize IngressRouter: {}", .{err});
            std.process.exit(1);
        };
        ingress_router.cfg = &cfg;

        const rt = runtime.StackRuntime{
            .config = cfg,
            .requested_backend = cfg.backend,
            .active_backend = selected_kind,
            .state = .ready,
            .workers = workers,
            .allocator = alloc,
            .backend = backend,
            .completion_sink = output_sink_compat.CompletionSink.default(null),
            .tx_output_context = undefined,
            .tx_output_sink = output_sink_compat.TxOutputSink.default(null),
            .shards = shards,
            .worker_mode = worker_mode,
            .topology = topology,
            .rx_workers = rx_workers,
            .processing_workers = processing_workers,
            .adaptive_monitor = AdaptiveMonitor.init(),
            .stage_scheduler = @import("stage_scheduler.zig").DrrScheduler.init(@intCast(@min(effective_queue_count, @as(u32, @intCast(shards.len))))),
            .total_packets = .init(0),
            .shared_net_cache = caches.shared_net_cache,
            .shared_flow_cache = caches.shared_flow_cache,
            .shared_session_table = caches.shared_session_table,
            .runtime_registry = runtime_registry,
            .runtime_pool = runtime_pool,
            .detached_tx_registry = detached_registry,
            .detached_reclaim_directory = detached_reclaim_directory,
            .ingress_router = ingress_router,
        };

        obs_stats.reset();

        if (selected_kind == .af_xdp) {
            const cb = struct {
                fn onMapReady(queue_id: u32) void {
                    const runtime_rt = get();
                    for (runtime_rt.shards) |*shard| {
                        if (shard.queue_id == queue_id) {
                            var l_iter = shard.sessionTable().listener_in_use.iterator(.{});
                            while (l_iter.next()) |idx| {
                                const l = &shard.sessionTable().listeners[idx];
                                if (!l.runtime_state.xskmap_registered) {
                                    l.markXskmapRegistered();
                                }
                            }
                            break;
                        }
                    }
                }
            }.onMapReady;
            af_xdp_backend.setXskMapReadyCallback(cb);
        }

        startRuntimeServices(&rt, cfg);

        config_mod.freeze();
        std.log.info("getOrInit: global config frozen (hot-path fields locked)", .{});
    }

    return getOrNull() orelse unreachable; // unreachable-proof: the init branch above published ServerContext.runtime before returning
}

fn crashSignalHandler(sig: std.os.linux.SIG) callconv(.c) void {
    af_xdp_backend.af_xdp.unregisterAllPorts();
    var act = std.os.linux.Sigaction{ .handler = .{ .handler = std.os.linux.SIG.DFL }, .mask = std.os.linux.sigemptyset(), .flags = 0 };
    _ = std.os.linux.sigaction(sig, &act, null);
    _ = std.os.linux.syscall2(std.os.linux.SYS.kill, @intCast(std.os.linux.getpid()), @intCast(@intFromEnum(sig)));
}

/// 控制面低频维护 tick——检测并恢复 Stale Runtime。
/// 只在注册表锁定内操作（runtime_registry），不触碰数据面热路径。
/// 每 1s 执行一次；超时阈值取 registry 缺省心跳窗口。
fn controlPlaneStaleRuntimeTick(ctx: *anyopaque) void {
    const rt: *runtime.StackRuntime = @ptrCast(@alignCast(ctx));
    var ts: std.os.linux.timespec = undefined;
    _ = std.os.linux.clock_gettime(.MONOTONIC, &ts);
    const now_ns = @as(u64, @intCast(ts.sec)) * 1_000_000_000 + @as(u64, @intCast(ts.nsec));
    const timeout_ns: u64 = @as(u64, g_server_context.config().stale_runtime_timeout_ms) * std.time.ns_per_ms;
    _ = rt.recoverStaleRuntimes(now_ns, timeout_ns) catch {
        swallowed.note(.runtime_best_effort);
    };
}

fn setupCrashHandlers() void {
    // 此处只捕获真正的故障信号。SIGINT/SIGTERM 必须留给
    // 守护进程入口，使其能跳出主循环并执行
    // `runtime.shutdown()`；若从该处理器重新抛出它们，会在任何清理运行
    // 之前（以及 systemd 看到优雅停止之前）
    // 终止进程。
    var act = std.os.linux.Sigaction{ .handler = .{ .handler = crashSignalHandler }, .mask = std.os.linux.sigemptyset(), .flags = 0 };
    _ = std.os.linux.sigaction(.SEGV, &act, null);
    _ = std.os.linux.sigaction(.ABRT, &act, null);
    _ = std.os.linux.sigaction(.FPE, &act, null);
    _ = std.os.linux.sigaction(.ILL, &act, null);
    _ = std.os.linux.sigaction(.BUS, &act, null);
}

pub fn shutdown() void {
    if (getOrNull()) |rt| {
        logRuntimeSummary("shutdown", rt);
        trace_mod.stop();
        sampler_mod.stopSampling();
        // 取消控制面 Io.Group 全部周期任务并回收 worker 池。
        if (g_server_context.control_plane_io_group) |*group| {
            group.deinit();
            g_server_context.control_plane_io_group = null;
        }
        mgmt_api.stop();
        rt.state = .shutting_down;
        observability.emitDiagLine(rt);
        for (rt.runtime_registry.entries[0..rt.runtime_registry.count]) |slot| {
            const entry = slot.entry;
            if (entry.state == .running) rt.runtime_registry.stop(entry.runtime_id) catch {
                swallowed.note(.runtime_best_effort);
            };
        }
        // 先汇合 IO owner 再清除其邮箱，然后在 shard/物理资源仍存活时
        // 排空仅含值的 TX owner 命令。
        // 汇合会停止生产者；但不会销毁 QueueOwner 状态。
        @import("io_manager.zig").shutdown();
        var shutdown_round: usize = 0;
        while (shutdown_round < 16) : (shutdown_round += 1) {
            for (rt.shards) |*shard| {
                shard.processPendingFreePackets();
                _ = shard.drainTxOwnerCommands(g_server_context.config().worker_budget) catch |err| blk: {
                    std.log.warn("detached TX owner drain before purge failed queue={} err={}", .{ shard.queue_id, err });
                    break :blk 0;
                };
            }
            _ = rt.purgePendingTx();
            _ = rt.claimAllDetachedFallbacks();
            for (rt.shards) |*shard| {
                shard.processPendingFreePackets();
                _ = shard.drainTxOwnerCommands(g_server_context.config().worker_budget) catch |err| blk: {
                    std.log.warn("detached TX owner drain after purge failed queue={} err={}", .{ shard.queue_id, err });
                    break :blk 0;
                };
            }
            if (rt.detached_tx_registry == null or rt.detached_tx_registry.?.activeCount() == 0)
                break;
            // 零进展的一轮不能证明某个终止记录无法恢复：
            // 后端回调与 owner 邮箱可能在下一轮已汇合 owner 遍历中
            // 变为可运行。在失败关闭之前，应耗尽有界的
            // 关闭轮次。
        }
        if (rt.detached_tx_registry) |registry| {
            // 只要仍有 detached 记录持有回调、租约、操作或
            // 终止动作，逻辑关闭就不得销毁物理 owner。
            // 保持运行时原样并失败关闭，使后续 owner 排空可以重试，
            // 而不是留下悬空句柄。
            if (registry.activeCount() != 0) {
                std.log.err("detached TX registry still has {} active records; physical shutdown deferred", .{registry.activeCount()});
                return;
            }
        }
        if (rt.detached_reclaim_directory) |directory| {
            if (directory.activeCount() != 0) {
                std.log.err("detached reclaim directory still has {} sidecars; physical shutdown deferred", .{directory.activeCount()});
                return;
            }
        }
        // 只有在停止准入、清除待处理信封，并且 detached 授权与其
        // 物理 PacketBuf 边车均已为空之后，
        // 才会注销后端端口。
        for (rt.shards) |*shard| {
            if (!shard.teardownReady()) {
                std.log.err("detached TX shard teardown deferred; owner state remains active queue={} tx_owner={} tx_agg={} tx_depth={} pending_tx={} pending_env={} rx_pending={} rx_refs={} rx_cb_refs={}", .{
                    shard.queue_id,
                    shard.tx_owner_commands.depth(),
                    shard.tx_agg_queue.depth(),
                    shard.runtime_context.txDepth(),
                    shard.pending_tx_count,
                    shard.pending_tx_envelope_count,
                    shard.pending_physical_rx.len(),
                    shard.physical_rx_refs.load(.acquire),
                    shard.physical_rx_callback_refs.load(.acquire),
                });
                return;
            }
        }
        af_xdp_backend.af_xdp.unregisterAllPorts();
        var shards_deinitialized = true;
        for (rt.shards) |*shard| {
            if (!shard.deinit()) shards_deinitialized = false;
        }
        if (!shards_deinitialized) {
            std.log.err("detached TX shard teardown deferred; keeping runtime ownership alive", .{});
            return;
        }
        if (rt.detached_reclaim_directory) |directory| {
            directory.deinit() catch |err| {
                std.log.err("detached reclaim directory deinit failed; physical shutdown deferred: {}", .{err});
                return;
            };
            rt.allocator.destroy(directory);
            rt.detached_reclaim_directory = null;
        }
        if (rt.detached_tx_registry) |registry| {
            if (registry.deinit()) |_| {
                rt.allocator.destroy(registry);
                rt.detached_tx_registry = null;
            } else |err| {
                std.log.err("detached TX registry deinit failed; physical shutdown deferred: {}", .{err});
                return;
            }
        }
        rt.allocator.free(rt.shards);
        rt.runtime_pool.deinit();
        rt.ingress_router.deinit();
        if (rt.shared_net_cache) |net_cache| {
            net_cache.deinit();
        }
        if (rt.shared_flow_cache) |fc| {
            fc.deinit();
        }
        if (rt.topology) |*topo| {
            topo.deinit(rt.allocator);
        }
        rt.backend.deinit();
        rt.runtime_registry.deinit();
        rt.allocator.free(rt.workers);
        common_log.deinit();
    }
    // 先清除发布门闸再清理存储，使并发读者绝不会
    // 观察到 `ready == true` 却得到空值或部分值。
    g_server_context.runtime_ready.store(false, .release);
    g_server_context.runtime = null;
}
