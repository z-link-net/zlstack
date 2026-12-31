//! App Stack 管理器。
//! 从 app_context.zig 拆分：AppStackManager 生命周期、app/port/flow 路由
//! 注册与投影、app worker 循环、全局单例。
const std = @import("std");
const config_mod = @import("../../config.zig");
const app_runtime_mod = @import("app_runtime.zig");
const app_handle_mod = @import("app_handle.zig");
const completion = @import("../../core/completion.zig");
const zlink = @import("zlink");
const PacketBuf = zlink.buffer.PacketBuf;
const zabi = @import("zlstack_abi");
const App = @import("../../ipc/uds/app.zig").App;
const Mutex = @import("../../ipc/uds/app.zig").Mutex;
const rx_batch_mod = @import("../datapath/rx_batch.zig");
const runtime_debug_mod = @import("../core/runtime_debug.zig");
const app_context_mod = @import("app_context.zig");
const build_options = @import("build_options");
const swallowed = @import("../../common/swallowed.zig");
const worker_util = @import("../worker/worker_util.zig");
const shard_direct_consume = @import("shard_direct_consume.zig");

const AppContext = app_context_mod.AppContext;

/// 把 AppShard worker 的 futex 睡眠状态发布到共享池 flags 的 per-worker
/// 位图，供 zlcore 在 shard-direct 模式下跳过“无 worker 睡眠”的 eventfd
/// 通知；睡眠边沿才写 flags，不进入逐包路径。
fn markAppShardSleeping(ctx: *AppContext, shard_index: usize, sleeping: bool) void {
    if (!ctx.shard_direct_active.load(.acquire)) return;
    const raw = ctx.getApp() orelse return;
    const app: *App = @ptrCast(@alignCast(raw));
    if (!app.has_shm_pool or app.pool_closed) return;
    const bit = zabi.shm_pool.ShmWakeFlags.appWorkerSleepingBit(shard_index) orelse return;
    if (sleeping) {
        _ = app.shm_pool.header.flags.fetchOr(bit, .seq_cst);
    } else {
        _ = app.shm_pool.header.flags.fetchAnd(~bit, .seq_cst);
    }
}

pub const AppStackManager = struct {
    pub const RUNTIME_ID_BASE: u16 = 0x8000;
    pub const MAX_RUNTIME_IDS: usize = 64;

    allocator: std.mem.Allocator,
    apps: std.AutoHashMap(u32, *AppContext),

    // 面向 IO Worker 的快速无锁路由表：port -> app_id。
    // 大小 65536 覆盖所有 TCP/UDP port。0 表示未绑定。
    port_to_app_map: [65536]u32,

    // 数据路径中 app_id -> AppContext 查找的快速数组。
    // 目前 MAX_APPS 暂定为 1024。
    app_contexts: [1024]?*AppContext,
    runtime_contexts: [MAX_RUNTIME_IDS]?*AppContext,
    runtime_reserved: [MAX_RUNTIME_IDS]bool,
    runtime_generations: [MAX_RUNTIME_IDS]u64,

    lock: Mutex = .{},
    active_apps_count: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    /// 在解析带代际的 AppRuntime 句柄时保护原子 runtime-context 表的
    /// 读者。unregister 先清表，
    /// 再等待清表前的读者退出，之后才把 context 交还给其
    /// teardown 所有者。
    runtime_lookup_readers: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),

    pub fn init(allocator: std.mem.Allocator) AppStackManager {
        var self: AppStackManager = undefined;
        self.initInPlace(allocator);
        return self;
    }

    /// 直接在调用方自有的存储中初始化大型路由表。
    /// 全局单例使用此入口，以避免在测试/worker 栈上
    /// 产生数兆字节的返回临时对象。
    pub fn initInPlace(self: *AppStackManager, allocator: std.mem.Allocator) void {
        self.* = .{
            .allocator = allocator,
            .apps = std.AutoHashMap(u32, *AppContext).init(allocator),
            .port_to_app_map = [_]u32{0} ** 65536,
            .app_contexts = [_]?*AppContext{null} ** 1024,
            .runtime_contexts = [_]?*AppContext{null} ** MAX_RUNTIME_IDS,
            .runtime_reserved = [_]bool{false} ** MAX_RUNTIME_IDS,
            .runtime_generations = [_]u64{0} ** MAX_RUNTIME_IDS,
        };
    }

    pub fn createAppContext(self: *AppStackManager, app_id: u32, app_shard_id: u16, cfg: *const config_mod.Config) !*AppContext {
        return self.createAppContextWithHandle(app_id, try app_handle_mod.AppRuntimeHandle.init(app_shard_id, 1), cfg);
    }

    pub fn createAppContextWithHandle(self: *AppStackManager, app_id: u32, app_handle: app_handle_mod.AppRuntimeHandle, cfg: *const config_mod.Config) !*AppContext {
        const stack = app_runtime_mod.AppRuntime.createWithHandle(
            self.allocator,
            app_id,
            app_handle,
            cfg.*,
        ) catch |err| {
            self.releaseRuntimeHandle(app_handle);
            return err;
        };
        var stack_owned = true;
        errdefer if (stack_owned) stack.deinit();
        const ctx = AppContext.init(self.allocator, app_id, stack) catch |err| {
            self.releaseRuntimeHandle(app_handle);
            return err;
        };
        stack_owned = false;
        errdefer ctx.deinit();
        self.registerAppStack(app_id, ctx) catch |err| {
            self.releaseRuntimeHandle(app_handle);
            return err;
        };

        // 每个 shard 生成一个处理线程。每个 shard 拥有独立 Engine、
        // SessionTable 与 protocol_lock。所有线程共享 AppContext
        // 队列。若任一线程生成失败，unregisterAppStack 会在
        // context/Engine 拆除前移除所有查找可见性。
        const shard_id_base: u16 = @intCast(app_handle.slot);
        var spawned_count: usize = 0;
        errdefer {
            for (ctx.worker_threads[0..spawned_count]) |*t| {
                t.join();
            }
            _ = self.unregisterAppStack(app_id);
        }
        for (ctx.worker_threads, 0..) |*wt, i| {
            const shard_worker_id: u16 = shard_id_base + @as(u16, @intCast(i));
            wt.* = std.Thread.spawn(.{}, appWorkerLoop, .{ ctx, shard_worker_id, @as(u16, @intCast(i)) }) catch |err| {
                _ = self.unregisterAppStack(app_id);
                return err;
            };
            spawned_count += 1;
        }
        ctx.spawned_thread_count = spawned_count;
        ctx.stack_runtime.enableProtocolCommandLane();

        return ctx;
    }

    /// 为新绑定的 App 分配非 IO runtime 身份。App ID
    /// 单调递增，可能超出固定的 App 数量，因此据此派生该值
    /// 最终会与活跃的连接/listener 句柄别名冲突。
    /// 每次分配都推进槽位代际，包括复用在內。
    pub fn allocateRuntimeHandle(self: *AppStackManager, io_worker_count: u16) !app_handle_mod.AppRuntimeHandle {
        self.lock.lock();
        defer self.lock.unlock();

        _ = io_worker_count;
        var slot: usize = 0;
        while (slot < MAX_RUNTIME_IDS) : (slot += 1) {
            const candidate = RUNTIME_ID_BASE + @as(u16, @intCast(slot));
            var in_use = self.runtime_reserved[slot];
            if (!in_use) {
                var it = self.apps.valueIterator();
                while (it.next()) |ctx| {
                    if (ctx.*.stack_runtime.runtime_id == candidate) {
                        in_use = true;
                        break;
                    }
                }
            }
            if (in_use) continue;

            var generation = self.runtime_generations[slot] +% 1;
            if (generation == 0) generation = 1;
            self.runtime_generations[slot] = generation;
            self.runtime_reserved[slot] = true;
            return try app_handle_mod.AppRuntimeHandle.init(candidate, generation);
        }
        return error.NoFreeRuntimeId;
    }

    /// 旧式分配入口。新建 App 必须保留
    /// allocateRuntimeHandle 返回的完整 AppRuntimeHandle。
    pub fn allocateRuntimeId(self: *AppStackManager, io_worker_count: u16) !u16 {
        return @intCast((try self.allocateRuntimeHandle(io_worker_count)).slot);
    }

    pub fn releaseRuntimeHandle(self: *AppStackManager, handle: app_handle_mod.AppRuntimeHandle) void {
        self.lock.lock();
        defer self.lock.unlock();
        if (handle.slot < RUNTIME_ID_BASE) return;
        const slot = handle.slot - RUNTIME_ID_BASE;
        if (slot < MAX_RUNTIME_IDS and
            @atomicLoad(?*AppContext, &self.runtime_contexts[slot], .acquire) == null and
            self.runtime_generations[slot] == handle.generation)
        {
            self.runtime_reserved[slot] = false;
        }
    }

    pub fn releaseRuntimeId(self: *AppStackManager, runtime_id: u16) void {
        self.lock.lock();
        defer self.lock.unlock();
        if (runtime_id < RUNTIME_ID_BASE) return;
        const slot = runtime_id - RUNTIME_ID_BASE;
        if (slot < MAX_RUNTIME_IDS and
            @atomicLoad(?*AppContext, &self.runtime_contexts[slot], .acquire) == null)
        {
            self.runtime_reserved[slot] = false;
        }
    }

    pub inline fn getAppContextForRuntime(self: *const AppStackManager, runtime_id: u16) ?*AppContext {
        if (runtime_id < RUNTIME_ID_BASE) return null;
        const slot = runtime_id - RUNTIME_ID_BASE;
        if (slot >= MAX_RUNTIME_IDS) return null;
        return @atomicLoad(?*AppContext, &self.runtime_contexts[slot], .acquire);
    }

    pub fn getAppContextForRuntimeHandle(self: *AppStackManager, handle: app_handle_mod.AppRuntimeHandle) ?*AppContext {
        self.lock.lock();
        defer self.lock.unlock();
        const ctx = self.getAppContextForRuntime(@intCast(handle.slot)) orelse return null;
        if (ctx.stack_runtime.generation != handle.generation) return null;
        return ctx;
    }

    /// 在持有 manager 同步时解析并 retain 一个 AppRuntime context。
    /// 调用方必须把结果与 releaseIngress() 配对；这关闭了
    /// 代际校验与 mailbox 消费之间的 teardown 窗口。
    pub fn getAppContextForRuntimeHandleRetained(self: *AppStackManager, handle: app_handle_mod.AppRuntimeHandle) ?*AppContext {
        return self.getAppContextForRuntimeHandleRetainedFast(handle);
    }

    /// 无锁数据面查找。runtime 表以原子指针发布，读者屏障
    /// 关闭了在 App teardown 期间从加载 context 到 retain
    /// 其 ingress 生命周期之间的间隙。
    pub fn getAppContextForRuntimeHandleRetainedFast(self: *AppStackManager, handle: app_handle_mod.AppRuntimeHandle) ?*AppContext {
        _ = self.runtime_lookup_readers.fetchAdd(1, .acq_rel);
        defer _ = self.runtime_lookup_readers.fetchSub(1, .acq_rel);

        const ctx = self.getAppContextForRuntime(@intCast(handle.slot)) orelse return null;
        if (ctx.stack_runtime.generation != handle.generation) return null;
        if (!ctx.retainIngress()) return null;
        return ctx;
    }

    pub fn getAppContextForRuntimeRetained(self: *AppStackManager, runtime_id: u16, generation: u64) ?*AppContext {
        return self.getAppContextForRuntimeHandleRetainedFast(.{ .slot = runtime_id, .generation = generation });
    }

    /// 在持有 manager 同步时 retain 一个旧式 runtime 槽位 context。
    /// 旧式句柄不携带代际，因此只校验槽位身份。
    pub fn getAppContextForRuntimeIdRetained(self: *AppStackManager, runtime_id: u16) ?*AppContext {
        self.lock.lock();
        defer self.lock.unlock();
        const ctx = self.getAppContextForRuntime(runtime_id) orelse return null;
        if (!ctx.retainIngress()) return null;
        return ctx;
    }

    /// 在 manager 锁下复制已 retain 的存活 context；
    /// 在释放该锁之前不获取任何应用锁。context 的 ingress
    /// 引用会阻止 teardown，直到相应的发布结束。
    pub fn publishArpReply(self: *AppStackManager, ip: u32, mac: [6]u8, local_ip: u32, local_mac: [6]u8, now_ns: u64) void {
        var retained: [MAX_RUNTIME_IDS]*AppContext = undefined;
        var count: usize = 0;
        self.lock.lock();
        for (&self.runtime_contexts) |*entry| {
            if (@atomicLoad(?*AppContext, entry, .acquire)) |ctx| {
                if (ctx.retainIngress()) {
                    retained[count] = ctx;
                    count += 1;
                }
            }
        }
        self.lock.unlock();
        for (retained[0..count]) |ctx| {
            for (ctx.stack_runtime.app_shards) |*shard| {
                _ = shard.protocol.acceptArpReply(ip, mac, local_ip, local_mac, now_ns);
            }
            ctx.releaseIngress();
        }
    }

    /// 仅测试用的生命周期接缝。
    /// AppRuntime 探针中的 SessionTable 与 Engine 构造不得与 App worker 的归属循环竞争。
    pub fn stopWorkerForTest(self: *AppStackManager, ctx: *AppContext) void {
        _ = self;
        ctx.stack_runtime.disableProtocolCommandLane();
        ctx.is_running.store(false, .release);
        for (ctx.worker_threads[0..ctx.spawned_thread_count]) |*t| {
            t.join();
        }
        ctx.spawned_thread_count = 0;
    }

    /// stopWorkerForTest 的仅测试用对应物。生产 teardown 使用
    /// AppContext.deinit，且绝不重启已停止的 context。
    pub fn startWorkerForTest(self: *AppStackManager, ctx: *AppContext) !void {
        _ = self;
        ctx.is_running.store(true, .release);
        const shard_id_base: u16 = @intCast(ctx.stack_runtime.runtime_id);
        var spawned_count: usize = 0;
        errdefer {
            for (ctx.worker_threads[0..spawned_count]) |*t| {
                t.join();
            }
            ctx.is_running.store(false, .release);
        }
        for (ctx.worker_threads, 0..) |*wt, i| {
            const shard_worker_id: u16 = shard_id_base + @as(u16, @intCast(i));
            wt.* = std.Thread.spawn(.{}, appWorkerLoop, .{ ctx, shard_worker_id, @as(u16, @intCast(i)) }) catch |err| {
                return err;
            };
            spawned_count += 1;
        }
        ctx.spawned_thread_count = spawned_count;
        ctx.stack_runtime.enableProtocolCommandLane();
    }

    fn shardDirectCloseBarrier(user_data: ?*anyopaque, shard_index: u16, conn_id: u64) bool {
        const raw = user_data orelse return false;
        const ctx: *AppContext = @ptrCast(@alignCast(raw));
        return shard_direct_consume.hasPendingForConnInShard(ctx, shard_index, conn_id);
    }

    fn appWorkerLoop(ctx: *AppContext, shard_id: u16, shard_index: u16) void {
        const cfg = &ctx.stack_runtime.cfg;
        if (cfg.af_xdp_pin_cores) {
            const explicit_base = std.c.getenv("ZLSTACK_SHARD_CPU_BASE");
            const io_base: u32 = if (std.c.getenv("ZLSTACK_IO_CPU_BASE")) |v|
                (std.fmt.parseInt(u32, std.mem.span(v), 10) catch 1)
            else
                1;
            const queue_count: u32 = if (cfg.af_xdp_queue_count > 0) cfg.af_xdp_queue_count else 4;
            const io_end = io_base +| queue_count;
            // 确保 Daemon/Shard 线程严格约束在 NUMA Node 0 (CPU 0-7)，绝不侵入 WebWorker 专用的 CPU 8-15。
            // 默认把 App shard 绑定到 NUMA0 上 **未被 IO worker 占用** 的核心环：
            //   io_base=1, queue_count=4 -> 5,6,7,0（4 shard 各占一核；
            //   8 shard 按同环回绕共享 4 核，避免与忙轮询的 IO worker 抢同核导致
            //   app shard 得不到调度、RxHandoffLedger 塞满与 QUIC 超时）。
            // 显式 ZLSTACK_SHARD_CPU_BASE 仍保留旧 raw_target 语义。
            var target_core: u32 = 0;
            if (explicit_base) |v| {
                const base_cpu = std.fmt.parseInt(u32, std.mem.span(v), 10) catch 4;
                const raw_target = base_cpu + shard_index;
                target_core = if (raw_target >= 8 and base_cpu < 8)
                    (raw_target - 8)
                else if (raw_target >= 16)
                    (raw_target % 16)
                else
                    raw_target;
            } else if (io_base < 8 and queue_count > 0) {
                var avail: [8]u32 = undefined;
                var avail_count: usize = 0;
                const lower: u32 = @min(io_base, 8);
                const upper: u32 = @min(io_end, 8);
                for (0..8) |offset| {
                    const core: u32 = @intCast((upper + offset) % 8);
                    if (core >= lower and core < upper) continue;
                    avail[avail_count] = core;
                    avail_count += 1;
                }
                if (avail_count > 0) {
                    target_core = avail[shard_index % avail_count];
                } else {
                    target_core = 4 + (shard_index % 4);
                }
            } else {
                const raw_target = io_end + shard_index;
                target_core = if (raw_target >= 8 and io_end < 8)
                    (raw_target - 8)
                else if (raw_target >= 16)
                    (raw_target % 16)
                else
                    raw_target;
            }
            @import("../../common/util.zig").pinThreadToCore(target_core) catch {
                target_core = 4 + (shard_index % 4);
                @import("../../common/util.zig").pinThreadToCore(target_core) catch {
                    swallowed.note(.runtime_best_effort);
                };
            };
            std.log.info("App Worker {} started for app {} shard {} (pinned to core {})", .{ shard_id, ctx.app_id, shard_index, target_core });
        } else {
            std.log.info("App Worker {} started for app {} shard {} (launcher affinity)", .{ shard_id, ctx.app_id, shard_index });
        }
        const shard = ctx.stack_runtime.shardRuntime(shard_index);
        shard.bindOwnerThread();
        shard.protocol.setCloseBarrier(shardDirectCloseBarrier, @ptrCast(ctx));

        var idle_streak: usize = 0;
        var last_protocol_drive_ns: u64 = 0;
        var last_micro_reclaim_ns: u64 = 0;
        var local_tick: u32 = 0;
        var local_rounds: u32 = 0;
        var local_busy: u32 = 0;
        var local_idle: u32 = 0;
        var local_drive_calls: u32 = 0;

        // 优化项 15：本地寄存器化计数器累加，隔绝高频跨核原子写争用 (Cache-Bouncing)
        var local_typed_items: u64 = 0;
        var local_raw_items: u64 = 0;
        var local_rx_budget_yields: u64 = 0;
        var local_route_budget_yields: u64 = 0;
        var local_event_pressure_yields: u64 = 0;
        var local_effective_drive_calls: u64 = 0;
        var local_timer_late_max_ns: u64 = 0;
        var local_pull_rounds: u64 = 0;
        var local_pull_empty_rounds: u64 = 0;
        var local_pull_nonempty_rounds: u64 = 0;
        var local_pull_lane_scans: u64 = 0;
        var local_pull_items: u64 = 0;
        var local_pull_wait_ns: u64 = 0;
        // typed RX 排空让路告警的限流时钟（本 shard 线程私有，不共享）
        var last_drain_busy_warn_ns: u64 = 0;

        // 优化项 15：将 1024 槽位（>16KB）过大栈帧缩减为实际全局批次上限 256，大幅减轻 L1 Data Cache 压力
        const INGRESS_BATCH_CAP: usize = 256;
        var packets: [INGRESS_BATCH_CAP]?*PacketBuf = undefined;
        var raw_packets: [INGRESS_BATCH_CAP]*PacketBuf = undefined;

        // 优化项 15：Shard Worker 私有单调时钟，彻底消除 4 个 Worker 跨核争写 ctx.last_app_now_ns
        const runtime_tx = @import("../core/runtime_tx.zig");
        var local_now_ns: u64 = runtime_tx.monotonicNowNs();
        // 可选分 shard 每秒诊断（默认关闭，仅 ZLSTACK_SHARD_DIAG 设置时启用）。
        const shard_diag_enabled = std.c.getenv("ZLSTACK_SHARD_DIAG") != null;
        var shard_diag_last_ns: u64 = local_now_ns;
        var shard_diag_rounds: u64 = 0;
        var shard_diag_busy: u64 = 0;
        var shard_diag_typed: u64 = 0;
        var shard_diag_direct: u64 = 0;
        var shard_diag_tx: u64 = 0;

        while (ctx.is_running.load(.acquire) and shard.is_running.load(.acquire)) {
            local_rounds += 1;
            ctx.drainRuntimeReleases();
            // P3 D3.3/D3.7: Shard-Direct copy TX 由本 AppShard 在 owner 内直接消费。
            const direct_tx_items: usize = if (ctx.shard_direct_active.load(.acquire))
                shard_direct_consume.drainForShard(ctx, shard_index, @max(@as(usize, cfg.tx_submit_budget), 1))
            else
                0;

            local_tick +%= 1;
            // 优化：避免在自旋空转时每轮无谓读取 CLOCK_MONOTONIC 系统时钟（vDSO 开销）
            // 生产态（idle_streak==0）也降到每 4 轮刷新一次：now_ns 仅用于 ms 级
            // 预算/超时判断，单轮误差通常为亚毫秒级（一轮最多 256 包）；完全空闲时
            // 保持每 64 轮兜底刷新，唤醒分支会立即刷新。
            const refresh_now = if (idle_streak == 0) (local_tick & 3) == 0 else (local_tick & 63) == 0;
            if (refresh_now) {
                local_now_ns = runtime_tx.monotonicNowNs();
                if ((local_tick & 63) == 0) {
                    ctx.last_app_now_ns.store(local_now_ns, .monotonic);
                }
            }
            const now_ns = local_now_ns;

            const command_count = if (shard.protocol.hasPendingProtocolCommands())
                shard.protocol.drainProtocolCommands(@max(@as(usize, cfg.tx_submit_budget), 1)) catch |err| blk: {
                    if (err != error.ExecutionOwnerUnbound and err != error.RuntimeNotReady) {
                        std.log.warn("App Runtime protocol command drain failed app_id={} shard={} err={any}", .{ ctx.app_id, shard_index, err });
                    }
                    break :blk @as(usize, 0);
                }
            else
                0;
            // STAGE3 空轮快路径:实测 99.3% 轮次为空轮(4s 采样 34.86M 轮 vs 0.25M 忙轮)。
            // 先做廉价待处理探测;空轮下引擎探针(事件深度/workPending/nextDeadline)
            // 降到每 8 轮一次,有任一廉价工作信号时立即做完整探针(与原行为一致)。
            const typed_pending = ctx.stack_runtime.shardHasTypedRxPending(shard_index);
            local_pull_rounds += 1;
            local_pull_lane_scans += 1;
            if (typed_pending) local_pull_nonempty_rounds += 1 else local_pull_empty_rounds += 1;
            const ingress_pending = !ctx.ingress_queue.isEmpty();
            const runtime_rx_pending = ctx.runtimeRxEventDepthForShard(shard_index) != 0;
            const tx_ready_pending = shard.hasTxReadyPending();
            const cheap_work = command_count != 0 or typed_pending or ingress_pending or runtime_rx_pending or direct_tx_items != 0 or tx_ready_pending;
            const engine_probe_interval = @max(cfg.app_shard_engine_probe_interval_rounds, 1);
            const engine_probe_now = cheap_work or idle_streak == 0 or (local_tick % engine_probe_interval) == 0;
            const configured_events = @max(@as(usize, cfg.max_events), 1);
            const event_high_watermark = @max((configured_events * 3) / 4, 1);
            const event_low_watermark = @max(configured_events / 2, 1);
            var priority_driven = false;
            // STAGE3:事件深度单次读取并比较双水位(原每轮两次 engine 查询);
            // 高压驱动后重读一次以保持与原语义一致。
            var protocol_event_depth: usize = 0;
            if (engine_probe_now) {
                protocol_event_depth = ctx.stack_runtime.shardProtocolEventDepth(shard_index);
                if (protocol_event_depth >= event_high_watermark) {
                    priority_driven = true;
                    _ = ctx.stack_runtime.shardDriveBounded(shard_index, now_ns, @max(@as(usize, cfg.engine_event_budget), 1)) catch {
                        swallowed.note(.runtime_best_effort);
                    };
                    local_effective_drive_calls += 1;
                    protocol_event_depth = ctx.stack_runtime.shardProtocolEventDepth(shard_index);
                }
            }
            const rx_admission_blocked = protocol_event_depth >= event_low_watermark;
            if (rx_admission_blocked) local_event_pressure_yields += 1;
            var typed_count: usize = 0;
            var drain_passes: u32 = 0;
            var rx_burst_t0: u64 = 0;
            const rx_budget = @max(@as(usize, cfg.protocol_ingest_budget), 1);
            // 单轮注入上限不超过单连接 RX 队列容量的一半，并在每轮注入后立即
            // 排空 Runtime RX 事件进 App SHM 环，防止高并发 UDP/TCP 突发在尚未
            // 消费前直接灌爆 zlink 的 conn_rx_queues（默认容量 64）。
            const step_budget = @min(rx_budget, @max(@as(usize, cfg.max_rx_frames_per_conn) / 2, 16));
            const rx_t0 = if (comptime build_options.enable_stage_profiling) runtime_tx.monotonicNowNs() else 0;
            if (!rx_admission_blocked and typed_pending) {
                while (drain_passes < @max(cfg.app_rx_drain_max_passes, 1)) : (drain_passes += 1) {
                    const drained = ctx.stack_runtime.shardDrainTypedRx(shard_index, now_ns, step_budget) catch |err| switch (err) {
                        error.RuntimeNotReady, error.ExecutionOwnerUnbound => 0,
                        else => blk: {
                            // ExecutionOwnerBusy 意味着本 shard 的一整轮排空被丢弃（owner 正被
                            // 另一线程持有），必须计数；但逐轮打日志会把每秒数十行 stderr 写入
                            // 压进数据面线程，污染 A/B 的尾延迟口径，故限流到每秒一行，精确
                            // 分布由 completion_scan 的 UDP_PUSH 行附带给出。
                            ctx.recordTypedRxDrainBusy(shard_index);
                            const busy_now_ns = runtime_tx.monotonicNowNs();
                            if (busy_now_ns -| last_drain_busy_warn_ns >= std.time.ns_per_s) {
                                last_drain_busy_warn_ns = busy_now_ns;
                                std.log.warn("App Runtime typed RX drain failed app_id={} shard={} err={any} (throttled 1/s)", .{ ctx.app_id, shard_index, err });
                            }
                            break :blk 0;
                        },
                    };
                    typed_count += drained;
                    if (drained > 0) {
                        _ = ctx.drainRuntimeRxEvents(shard_index, rx_budget);
                    }
                    if (drained < step_budget or ctx.stack_runtime.shardRxBacklog(shard_index) == 0) break;
                    // 惰性启动突发时钟：只有真正需要
                    // 第二次满预算轮次时它才有意义。
                    if (rx_burst_t0 == 0) {
                        rx_burst_t0 = runtime_tx.monotonicNowNs();
                    } else if (runtime_tx.monotonicNowNs() -| rx_burst_t0 >= @as(u64, cfg.app_rx_drain_budget_us) * std.time.ns_per_us) {
                        break;
                    }
                }
            }
            if (comptime build_options.enable_stage_profiling) {
                _ = ctx.worker_rx_ns.fetchAdd(runtime_tx.monotonicNowNs() -| rx_t0, .monotonic);
            }
            local_typed_items += typed_count;
            if (typed_count != 0) local_pull_items += typed_count;
            if (typed_count >= rx_budget) local_rx_budget_yields += 1;

            // 优化项 15：入站队列空检查快路径（99.9% 流量走 Typed RX，直接绕过切片与 popBatch）
            var raw_count: usize = 0;
            var packet_count: usize = 0;
            const route_budget = @min(packets.len, @max(@as(usize, cfg.rx_route_budget), 1));
            if (!rx_admission_blocked and ingress_pending) {
                const route_t0 = if (comptime build_options.enable_stage_profiling) runtime_tx.monotonicNowNs() else 0;
                packet_count = ctx.ingress_queue.popBatch(packets[0..route_budget]);
                if (packet_count != 0) {
                    for (packets[0..packet_count]) |maybe_packet| {
                        if (maybe_packet) |packet| {
                            raw_packets[raw_count] = packet;
                            raw_count += 1;
                        }
                    }
                    if (raw_count != 0) {
                        ctx.stack_runtime.ingestPacketBatch(raw_packets[0..raw_count], now_ns) catch |err| {
                            std.log.warn("App Runtime ingress failed app_id={} err={any}", .{ ctx.app_id, err });
                        };
                    }
                }
                if (comptime build_options.enable_stage_profiling) {
                    _ = ctx.worker_route_ns.fetchAdd(runtime_tx.monotonicNowNs() -| route_t0, .monotonic);
                }
                local_raw_items += raw_count;
                if (packet_count >= route_budget) local_route_budget_yields += 1;
            }

            const drive_t0 = if (comptime build_options.enable_stage_profiling) runtime_tx.monotonicNowNs() else 0;
            const timer_due = last_protocol_drive_ns == 0 or
                now_ns -| last_protocol_drive_ns >= std.time.ns_per_ms;
            const did_pressure_drive = priority_driven;
            // STAGE3:base 触发(命令/RX 已有工作)时短路,不再每轮无条件查询
            // engine 的 work-pending 深度与 next-deadline(指令画像 2.0-3.0%)。
            var protocol_work_pending = false;
            const base_should_drive = command_count != 0 or typed_count != 0 or packet_count != 0 or runtime_rx_pending or rx_admission_blocked or direct_tx_items != 0 or tx_ready_pending;
            // 一条命令可能在不产生 RX 项
            // 或尚不可见的 protocol-work 提示的情况下排入 Engine 工作。在
            // 命令边沿驱动该 owner，使同步 send/close 不必等
            // 后续 timer 或 RX 轮次才冲刷其结果。
            const should_drive = if (!engine_probe_now)
                false
            else
                (base_should_drive or blk: {
                    if (did_pressure_drive) break :blk false;
                    protocol_work_pending = ctx.stack_runtime.shardProtocolWorkPending(shard_index);
                    const pre_drive_deadline = ctx.stack_runtime.shardNextDeadline(shard_index);
                    const deadline_due = if (pre_drive_deadline) |d| d <= now_ns else false;
                    if (pre_drive_deadline) |d| {
                        if (d <= now_ns) local_timer_late_max_ns = @max(local_timer_late_max_ns, now_ns - d);
                    }
                    break :blk protocol_work_pending or deadline_due or
                        (timer_due and ctx.stack_runtime.shardHasConnections(shard_index));
                });
            if (should_drive) {
                _ = ctx.stack_runtime.shardDriveBounded(shard_index, now_ns, @max(@as(usize, cfg.engine_event_budget), 1)) catch {
                    swallowed.note(.runtime_best_effort);
                };
                local_effective_drive_calls += 1;
                last_protocol_drive_ns = now_ns;
            }
            const runtime_rx_events = if (runtime_rx_pending or should_drive)
                ctx.drainRuntimeRxEvents(shard_index, @max(@as(usize, cfg.protocol_ingest_budget), 1))
            else
                0;
            if (should_drive or runtime_rx_events != 0) {
                shard_direct_consume.kickPendingRetries(ctx, shard_index);
            }
            if (comptime build_options.enable_stage_profiling) {
                _ = ctx.worker_drive_ns.fetchAdd(runtime_tx.monotonicNowNs() -| drive_t0, .monotonic);
            }
            local_drive_calls += 1;
            const reclaim_t0 = if (comptime build_options.enable_stage_profiling) runtime_tx.monotonicNowNs() else 0;
            // P0-PERF 阶段 10: 双层自适应 GC 回收机制：
            // 1. 每 100ms 执行全量兜底扫描（budget 4096），确保漏网 stale 连接无一遗漏；
            // 2. 每 2ms 执行轻量增量平摊回收（budget 64），快速消化短连接 churn，杜绝 close_pending_gc 积压。
            if (now_ns -% ctx.last_reclaim_ns[shard_index] >= @as(u64, cfg.reclaim_full_interval_ms) * std.time.ns_per_ms) {
                ctx.last_reclaim_ns[shard_index] = now_ns;
                last_micro_reclaim_ns = now_ns;
                _ = ctx.stack_runtime.shardReclaimClosedConns(shard_index, now_ns, @max(@as(usize, cfg.reclaim_full_budget), 1));
            } else if (now_ns -% last_micro_reclaim_ns >= @as(u64, cfg.reclaim_micro_interval_ms) * std.time.ns_per_ms) {
                last_micro_reclaim_ns = now_ns;
                _ = ctx.stack_runtime.shardReclaimClosedConns(shard_index, now_ns, cfg.reclaim_micro_budget);
            }
            if (comptime build_options.enable_stage_profiling) {
                _ = ctx.worker_reclaim_ns.fetchAdd(runtime_tx.monotonicNowNs() -| reclaim_t0, .monotonic);
            }
            const tx_t0 = if (comptime build_options.enable_stage_profiling) runtime_tx.monotonicNowNs() else 0;
            const tx_flushed = if (should_drive or protocol_work_pending)
                ctx.stack_runtime.shardFlushTxToIoBounded(shard_index, @max(@as(usize, cfg.tx_submit_budget), 1))
            else
                0;
            if (comptime build_options.enable_stage_profiling) {
                _ = ctx.worker_tx_ns.fetchAdd(runtime_tx.monotonicNowNs() -| tx_t0, .monotonic);
            }
            const total_work = command_count + typed_count + packet_count + runtime_rx_events + tx_flushed + direct_tx_items;
            if (shard_diag_enabled) {
                shard_diag_rounds += 1;
                if (total_work > 0) shard_diag_busy += 1;
                shard_diag_typed += typed_count;
                shard_diag_direct += direct_tx_items;
                shard_diag_tx += tx_flushed;
                if (now_ns -| shard_diag_last_ns >= std.time.ns_per_s) {
                    std.log.warn("SHARD_DIAG|shard={d}|rounds={d}|busy={d}|typed={d}|direct={d}|tx={d}|idle_streak={d}|rxev={d}|rx_pending={} ingress={} tx_ready={} backoff={d}", .{
                        shard_index, shard_diag_rounds, shard_diag_busy,                                       shard_diag_typed,             shard_diag_direct,         shard_diag_tx,
                        idle_streak, runtime_rx_events, ctx.stack_runtime.shardHasTypedRxPending(shard_index), !ctx.ingress_queue.isEmpty(), shard.hasTxReadyPending(), shard.direct_tx_backoff_until_ns,
                    });
                    shard_diag_last_ns = now_ns;
                    shard_diag_rounds = 0;
                    shard_diag_busy = 0;
                    shard_diag_typed = 0;
                    shard_diag_direct = 0;
                    shard_diag_tx = 0;
                }
            }
            if (total_work > 0) {
                local_busy += 1;
                idle_streak = 0;
            } else {
                local_idle += 1;
                idle_streak +%= 1;
                if (idle_streak < cfg.worker_idle_spin_count) {
                    std.atomic.spinLoopHint();
                } else {
                    // 进入等待前冲刷累积的指标
                    if (local_rounds > 0) {
                        _ = ctx.worker_rounds.fetchAdd(local_rounds, .monotonic);
                        _ = ctx.worker_busy_rounds.fetchAdd(local_busy, .monotonic);
                        _ = ctx.worker_idle_rounds.fetchAdd(local_idle, .monotonic);
                        _ = ctx.worker_drive_calls.fetchAdd(local_drive_calls, .monotonic);
                        local_rounds = 0;
                        local_busy = 0;
                        local_idle = 0;
                        local_drive_calls = 0;
                    }
                    if (local_typed_items > 0) {
                        _ = ctx.worker_typed_items.fetchAdd(local_typed_items, .monotonic);
                        local_typed_items = 0;
                    }
                    if (local_raw_items > 0) {
                        _ = ctx.worker_raw_items.fetchAdd(local_raw_items, .monotonic);
                        local_raw_items = 0;
                    }
                    if (local_rx_budget_yields > 0) {
                        _ = ctx.worker_rx_budget_yields.fetchAdd(local_rx_budget_yields, .monotonic);
                        local_rx_budget_yields = 0;
                    }
                    if (local_route_budget_yields > 0) {
                        _ = ctx.worker_route_budget_yields.fetchAdd(local_route_budget_yields, .monotonic);
                        local_route_budget_yields = 0;
                    }
                    if (local_event_pressure_yields > 0) {
                        _ = ctx.worker_event_pressure_yields.fetchAdd(local_event_pressure_yields, .monotonic);
                        local_event_pressure_yields = 0;
                    }
                    if (local_effective_drive_calls > 0) {
                        _ = ctx.worker_effective_drive_calls.fetchAdd(local_effective_drive_calls, .monotonic);
                        local_effective_drive_calls = 0;
                    }
                    if (local_timer_late_max_ns > 0) {
                        ctx.noteWorkerTimerLateMax(local_timer_late_max_ns);
                        local_timer_late_max_ns = 0;
                    }
                    if (local_pull_rounds > 0) {
                        _ = ctx.worker_pull_rounds.fetchAdd(local_pull_rounds, .monotonic);
                        _ = ctx.worker_pull_empty_rounds.fetchAdd(local_pull_empty_rounds, .monotonic);
                        _ = ctx.worker_pull_nonempty_rounds.fetchAdd(local_pull_nonempty_rounds, .monotonic);
                        _ = ctx.worker_pull_lane_scans.fetchAdd(local_pull_lane_scans, .monotonic);
                        _ = ctx.worker_pull_items.fetchAdd(local_pull_items, .monotonic);
                        _ = ctx.worker_pull_wait_ns.fetchAdd(local_pull_wait_ns, .monotonic);
                        local_pull_rounds = 0;
                        local_pull_empty_rounds = 0;
                        local_pull_nonempty_rounds = 0;
                        local_pull_lane_scans = 0;
                        local_pull_items = 0;
                        local_pull_wait_ns = 0;
                    }
                    // 自适应空闲休眠退避（由 zlstack.toml 配置）：
                    // 1. idle_streak < spin_count + 16（短间隙/轻度空闲）：休眠 worker_idle_sleep_min_us，兼顾超低唤醒延迟；
                    // 2. spin_count + 16 <= idle_streak < spin_count + 64（中度空闲/请求稀疏）：休眠 worker_idle_sleep_med_us；
                    // 3. idle_streak >= spin_count + 64（长期完全无流量空闲期）：休眠 worker_idle_sleep_max_ms，大幅减少系统调用与功耗。
                    // 若休眠时长为 0 则纯忙轮询。当有新报文或命令到达时，生产者均会触发 futex 唤醒，0 延迟恢复。
                    const min_thresh = cfg.worker_idle_spin_count +| cfg.worker_idle_medium_rounds;
                    const med_extra = @max(cfg.worker_idle_deep_rounds, cfg.worker_idle_medium_rounds);
                    const med_thresh = cfg.worker_idle_spin_count +| med_extra;
                    const pull_short_us = @min(cfg.worker_idle_sleep_min_us, cfg.rx_pull_short_idle_us);
                    const pull_med_us = @min(cfg.worker_idle_sleep_med_us, cfg.rx_pull_short_idle_us);
                    const pull_deep_ms = @min(cfg.worker_idle_sleep_max_ms, cfg.rx_pull_deep_idle_ms);
                    const backoff_ns: u64 = if (idle_streak < min_thresh)
                        @as(u64, pull_short_us) * std.time.ns_per_us
                    else if (idle_streak < med_thresh)
                        @as(u64, pull_med_us) * std.time.ns_per_us
                    else
                        @as(u64, pull_deep_ms) * std.time.ns_per_ms;
                    // B4：用协议引擎下一到期时间截断退避睡眠（精确触发 RTO/TLP/persist，
                    // 不睡过 deadline）；无定时器时保持 backoff。睡前重查队列的 lost-wakeup
                    // guard 不变（下方 work_after_register），本截断只缩短 futex 超时。
                    const engine_deadline = ctx.stack_runtime.shardNextDeadline(shard_index);
                    const direct_deadline = shard_direct_consume.nextRetryDeadlineNs(ctx, shard_index);
                    const next_deadline: ?u64 = blk: {
                        if (engine_deadline) |e| {
                            if (direct_deadline) |d| break :blk @min(e, d);
                            break :blk e;
                        }
                        break :blk direct_deadline;
                    };
                    // 空轮没有 timer/retry deadline 时复用本轮已采样的
                    // local now，避免每次进入 futex 前再做一次 vDSO clock_gettime。
                    // 有 deadline 时仍刷新时钟，保持 RTO/TLP/retry 不被陈旧时间拖后。
                    const sleep_now_ns = if (next_deadline != null)
                        runtime_tx.monotonicNowNs()
                    else
                        now_ns;
                    const sleep_ns = worker_util.computeDeadlineCappedSleep(backoff_ns, next_deadline, sleep_now_ns);
                    if (sleep_ns != 0) local_pull_wait_ns +%= sleep_ns;

                    if (sleep_ns > 0) {
                        const direct_wake_word = ctx.directWakeSeq(shard_index);
                        markAppShardSleeping(ctx, shard_index, true);
                        if (shard_index < ctx.worker_sleeping.len) {
                            ctx.worker_sleeping[shard_index].store(true, .seq_cst);
                        }
                        _ = ctx.sleeping_workers.fetchAdd(1, .acq_rel);
                        const observed: u32 = if (direct_wake_word) |word|
                            word.load(.acquire)
                        else if (shard_index < ctx.worker_wake_seq.len)
                            ctx.worker_wake_seq[shard_index].load(.acquire)
                        else
                            0;
                        // 生产者在登记前发布的工作由 level 谓词重查覆盖；登记后发布
                        // 则改变 expected 或唤醒已等待者。停止与 attach 切字也必须参与重查。
                        const work_after_register = ctx.workerWaitInvalidated(shard_index, direct_wake_word) or
                            ctx.runtimeRxEventDepthForShard(shard_index) != 0 or
                            ctx.stack_runtime.shardRxBacklog(shard_index) != 0 or
                            !ctx.ingress_queue.isEmpty() or
                            shard.protocol.hasPendingProtocolCommands() or
                            ctx.stack_runtime.shardProtocolWorkPending(shard_index) or
                            shard_direct_consume.hasRunnableInShard(ctx, shard_index, runtime_tx.monotonicNowNs()) or
                            shard.hasTxReadyPending();
                        if (!work_after_register and (direct_wake_word != null or shard_index < ctx.worker_wake_seq.len)) {
                            var timeout = std.os.linux.timespec{
                                .sec = @intCast(sleep_ns / std.time.ns_per_s),
                                .nsec = @intCast(sleep_ns % std.time.ns_per_s),
                            };
                            const wait_uaddr: *const anyopaque = if (direct_wake_word) |word|
                                @as(*const anyopaque, @ptrCast(&word.raw))
                            else
                                @as(*const anyopaque, @ptrCast(&ctx.worker_wake_seq[shard_index].inner));
                            _ = std.os.linux.futex(
                                wait_uaddr,
                                .{ .cmd = .WAIT, .private = direct_wake_word == null },
                                observed,
                                .{ .timeout = &timeout },
                                null,
                                0,
                            );
                        } else {
                            std.atomic.spinLoopHint();
                        }
                        markAppShardSleeping(ctx, shard_index, false);
                        if (shard_index < ctx.worker_sleeping.len) {
                            ctx.worker_sleeping[shard_index].store(false, .seq_cst);
                        }
                        _ = ctx.sleeping_workers.fetchSub(1, .acq_rel);
                    } else if (backoff_ns > 0 and idle_streak >= med_thresh) {
                        var yield_ts = std.os.linux.timespec{
                            .sec = 0,
                            .nsec = @intCast(@min(backoff_ns, @as(u64, cfg.worker_backoff_cap_us) * std.time.ns_per_us)),
                        };
                        _ = std.os.linux.nanosleep(&yield_ts, null);
                    } else {
                        std.atomic.spinLoopHint();
                    }
                    // 唤醒后立即刷新局部时钟
                    local_now_ns = runtime_tx.monotonicNowNs();
                    ctx.last_app_now_ns.store(local_now_ns, .monotonic);
                    local_idle = 0;
                }
            }

            // 每 512 轮周期性批量冲刷指标（大幅降低原子写频率）
            if (local_rounds >= 512) {
                _ = ctx.worker_rounds.fetchAdd(local_rounds, .monotonic);
                _ = ctx.worker_busy_rounds.fetchAdd(local_busy, .monotonic);
                _ = ctx.worker_idle_rounds.fetchAdd(local_idle, .monotonic);
                _ = ctx.worker_drive_calls.fetchAdd(local_drive_calls, .monotonic);
                local_rounds = 0;
                local_busy = 0;
                local_idle = 0;
                local_drive_calls = 0;
                if (local_typed_items > 0) {
                    _ = ctx.worker_typed_items.fetchAdd(local_typed_items, .monotonic);
                    local_typed_items = 0;
                }
                if (local_raw_items > 0) {
                    _ = ctx.worker_raw_items.fetchAdd(local_raw_items, .monotonic);
                    local_raw_items = 0;
                }
                if (local_rx_budget_yields > 0) {
                    _ = ctx.worker_rx_budget_yields.fetchAdd(local_rx_budget_yields, .monotonic);
                    local_rx_budget_yields = 0;
                }
                if (local_route_budget_yields > 0) {
                    _ = ctx.worker_route_budget_yields.fetchAdd(local_route_budget_yields, .monotonic);
                    local_route_budget_yields = 0;
                }
                if (local_event_pressure_yields > 0) {
                    _ = ctx.worker_event_pressure_yields.fetchAdd(local_event_pressure_yields, .monotonic);
                    local_event_pressure_yields = 0;
                }
                if (local_effective_drive_calls > 0) {
                    _ = ctx.worker_effective_drive_calls.fetchAdd(local_effective_drive_calls, .monotonic);
                    local_effective_drive_calls = 0;
                }
                if (local_timer_late_max_ns > 0) {
                    ctx.noteWorkerTimerLateMax(local_timer_late_max_ns);
                    local_timer_late_max_ns = 0;
                }
                if (local_pull_rounds > 0) {
                    _ = ctx.worker_pull_rounds.fetchAdd(local_pull_rounds, .monotonic);
                    _ = ctx.worker_pull_empty_rounds.fetchAdd(local_pull_empty_rounds, .monotonic);
                    _ = ctx.worker_pull_nonempty_rounds.fetchAdd(local_pull_nonempty_rounds, .monotonic);
                    _ = ctx.worker_pull_lane_scans.fetchAdd(local_pull_lane_scans, .monotonic);
                    _ = ctx.worker_pull_items.fetchAdd(local_pull_items, .monotonic);
                    _ = ctx.worker_pull_wait_ns.fetchAdd(local_pull_wait_ns, .monotonic);
                    local_pull_rounds = 0;
                    local_pull_empty_rounds = 0;
                    local_pull_nonempty_rounds = 0;
                    local_pull_lane_scans = 0;
                    local_pull_items = 0;
                    local_pull_wait_ns = 0;
                }
            }
        }
        if (local_timer_late_max_ns > 0) ctx.noteWorkerTimerLateMax(local_timer_late_max_ns);
        if (local_effective_drive_calls > 0) _ = ctx.worker_effective_drive_calls.fetchAdd(local_effective_drive_calls, .monotonic);
        if (local_rounds > 0) {
            _ = ctx.worker_rounds.fetchAdd(local_rounds, .monotonic);
            _ = ctx.worker_busy_rounds.fetchAdd(local_busy, .monotonic);
            _ = ctx.worker_idle_rounds.fetchAdd(local_idle, .monotonic);
            _ = ctx.worker_drive_calls.fetchAdd(local_drive_calls, .monotonic);
        }
        if (local_typed_items > 0) _ = ctx.worker_typed_items.fetchAdd(local_typed_items, .monotonic);
        if (local_raw_items > 0) _ = ctx.worker_raw_items.fetchAdd(local_raw_items, .monotonic);
        if (local_rx_budget_yields > 0) _ = ctx.worker_rx_budget_yields.fetchAdd(local_rx_budget_yields, .monotonic);
        if (local_route_budget_yields > 0) _ = ctx.worker_route_budget_yields.fetchAdd(local_route_budget_yields, .monotonic);
        if (local_event_pressure_yields > 0) _ = ctx.worker_event_pressure_yields.fetchAdd(local_event_pressure_yields, .monotonic);
        if (local_pull_rounds > 0) _ = ctx.worker_pull_rounds.fetchAdd(local_pull_rounds, .monotonic);
        if (local_pull_empty_rounds > 0) _ = ctx.worker_pull_empty_rounds.fetchAdd(local_pull_empty_rounds, .monotonic);
        if (local_pull_nonempty_rounds > 0) _ = ctx.worker_pull_nonempty_rounds.fetchAdd(local_pull_nonempty_rounds, .monotonic);
        if (local_pull_lane_scans > 0) _ = ctx.worker_pull_lane_scans.fetchAdd(local_pull_lane_scans, .monotonic);
        if (local_pull_items > 0) _ = ctx.worker_pull_items.fetchAdd(local_pull_items, .monotonic);
        if (local_pull_wait_ns > 0) _ = ctx.worker_pull_wait_ns.fetchAdd(local_pull_wait_ns, .monotonic);
        std.log.info("App Worker {} stopped for app {} shard {}", .{ shard_id, ctx.app_id, shard_index });
    }

    pub fn deinit(self: *AppStackManager) void {
        var it = self.apps.iterator();
        while (it.next()) |entry| {
            entry.value_ptr.*.deinit();
        }
        self.apps.deinit();
    }

    pub fn registerAppStack(self: *AppStackManager, app_id: u32, ctx: *AppContext) !void {
        self.lock.lock();
        defer self.lock.unlock();
        if (app_id >= 1024) return error.OutOfRange;
        if (self.apps.get(app_id) != null) return error.AppIdInUse;
        if (ctx.stack_runtime.runtime_id < RUNTIME_ID_BASE or
            ctx.stack_runtime.runtime_id - RUNTIME_ID_BASE >= MAX_RUNTIME_IDS) return error.RuntimeIdOutOfRange;
        const runtime_slot = ctx.stack_runtime.runtime_id - RUNTIME_ID_BASE;
        if (@atomicLoad(?*AppContext, &self.runtime_contexts[runtime_slot], .acquire) != null) return error.RuntimeIdInUse;
        if (self.runtime_generations[runtime_slot] == 0) {
            self.runtime_generations[runtime_slot] = ctx.stack_runtime.generation;
        } else if (self.runtime_generations[runtime_slot] != ctx.stack_runtime.generation) {
            return error.StaleGeneration;
        }
        try self.apps.put(app_id, ctx);
        @atomicStore(?*AppContext, &self.app_contexts[app_id], ctx, .release);
        @atomicStore(?*AppContext, &self.runtime_contexts[runtime_slot], ctx, .release);
        self.runtime_reserved[runtime_slot] = false;
        _ = self.active_apps_count.fetchAdd(1, .release);
    }

    pub fn unregisterAppStack(self: *AppStackManager, app_id: u32) ?*AppContext {
        self.lock.lock();
        if (app_id >= 1024) {
            self.lock.unlock();
            return null;
        }
        const removed = self.apps.fetchRemove(app_id);
        if (removed) |kv| {
            for (kv.value.ports.items) |port| {
                const current = @atomicLoad(u32, &self.port_to_app_map[port], .acquire);
                if (current == app_id) {
                    @atomicStore(u32, &self.port_to_app_map[port], 0, .release);
                }
            }
            @atomicStore(?*AppContext, &self.app_contexts[app_id], null, .release);
            const runtime_id = kv.value.stack_runtime.runtime_id;
            if (runtime_id >= RUNTIME_ID_BASE and runtime_id - RUNTIME_ID_BASE < MAX_RUNTIME_IDS) {
                const runtime_slot = runtime_id - RUNTIME_ID_BASE;
                @atomicStore(?*AppContext, &self.runtime_contexts[runtime_slot], null, .release);
                self.runtime_reserved[runtime_slot] = false;
            }
            _ = self.active_apps_count.fetchSub(1, .release);
            // 指针从无锁查找表移除后，
            // 由调用方负责 AppContext 的 teardown。
            self.lock.unlock();
            while (self.runtime_lookup_readers.load(.acquire) != 0) {
                std.atomic.spinLoopHint();
            }
            return kv.value;
        }
        self.lock.unlock();
        return null;
    }

    pub fn destroyAppContext(self: *AppStackManager, app_id: u32) void {
        if (self.unregisterAppStack(app_id)) |ctx| ctx.deinit();
    }

    fn projectPortForHandleLocked(
        self: *AppStackManager,
        app_id: u32,
        port: u16,
        runtime: app_handle_mod.AppRuntimeHandle,
    ) !void {
        const ctx = self.apps.get(app_id) orelse return error.AppNotFound;
        if (!ctx.stack_runtime.runtimeHandle().same(runtime)) return error.StaleGeneration;
        const existing = @atomicLoad(u32, &self.port_to_app_map[port], .acquire);
        if (existing != 0 and existing != app_id) {
            if (!ctx.stack_runtime.cfg.so_reuseport) return error.AddressInUse;
        }

        for (ctx.ports.items) |existing_port| {
            if (existing_port == port) {
                @atomicStore(u32, &self.port_to_app_map[port], app_id, .release);
                return;
            }
        }
        try ctx.ports.append(self.allocator, port);
        @atomicStore(u32, &self.port_to_app_map[port], app_id, .release);
    }

    /// 在 Router listener 发布成功之后发布
    /// port -> app_id 映射。Router 仍是权威。
    pub fn projectPortForHandle(self: *AppStackManager, app_id: u32, port: u16, runtime: app_handle_mod.AppRuntimeHandle) !void {
        self.lock.lock();
        defer self.lock.unlock();
        try self.projectPortForHandleLocked(app_id, port, runtime);
    }

    pub fn bindPortToApp(self: *AppStackManager, app_id: u32, port: u16) !void {
        self.lock.lock();
        defer self.lock.unlock();
        const ctx = self.apps.get(app_id) orelse return error.AppNotFound;
        try self.projectPortForHandleLocked(app_id, port, ctx.stack_runtime.runtimeHandle());
    }

    /// 仅当调用方仍持有确切的
    /// AppRuntime 代际时才移除 port 映射。这防止槽位复用后
    /// 旧 App 的迟到 close/teardown 清除替代 App 的映射。
    pub fn unbindPortForHandle(
        self: *AppStackManager,
        app_id: u32,
        port: u16,
        runtime: app_handle_mod.AppRuntimeHandle,
    ) !void {
        self.lock.lock();
        defer self.lock.unlock();
        const current = @atomicLoad(u32, &self.port_to_app_map[port], .acquire);
        if (current == 0) return;
        if (current != app_id) return error.NotOwner;
        if (self.apps.get(app_id)) |ctx| {
            if (!ctx.stack_runtime.runtimeHandle().same(runtime)) return error.StaleGeneration;
            var i: usize = 0;
            while (i < ctx.ports.items.len) : (i += 1) {
                if (ctx.ports.items[i] == port) {
                    _ = ctx.ports.orderedRemove(i);
                    break;
                }
            }
        }
        @atomicStore(u32, &self.port_to_app_map[port], 0, .release);
    }

    /// 仅当调用方仍持有该确切
    /// 旧式映射时才移除 port 映射。旧 App 的迟到 teardown
    /// 无法清除替代 App 的映射。
    pub fn unbindPortForApp(self: *AppStackManager, app_id: u32, port: u16) !void {
        self.lock.lock();
        defer self.lock.unlock();
        const current = @atomicLoad(u32, &self.port_to_app_map[port], .acquire);
        if (current == 0) return;
        if (current != app_id) return error.NotOwner;
        if (self.apps.get(app_id)) |ctx| {
            var i: usize = 0;
            while (i < ctx.ports.items.len) : (i += 1) {
                if (ctx.ports.items[i] == port) {
                    _ = ctx.ports.orderedRemove(i);
                    break;
                }
            }
        }
        @atomicStore(u32, &self.port_to_app_map[port], 0, .release);
    }

    /// 为兼容调用方保留的旧式 owner 推断包装。
    pub fn unbindPort(self: *AppStackManager, port: u16) void {
        const app_id = @atomicLoad(u32, &self.port_to_app_map[port], .acquire);
        if (app_id != 0) _ = self.unbindPortForApp(app_id, port) catch {
            swallowed.note(.runtime_best_effort);
        };
    }

    pub inline fn getAppContextForPort(self: *const AppStackManager, port: u16) ?*AppContext {
        const app_id = @atomicLoad(u32, &self.port_to_app_map[port], .acquire);
        if (app_id == 0 or app_id >= 1024) return null;
        return @atomicLoad(?*AppContext, &self.app_contexts[app_id], .acquire);
    }

    /// 当任一 App 持有存活连接时为 true。IO worker 轮询此值作为
    /// 廉价的"保持忙轮询"信号。连接位于 per-shard
    /// AppShard 会话表，而非物理 shard 会话表，因此这里
    /// 聚合各 shard 计数，而不是只检查物理 shard。
    /// 在快照安全的 app_contexts 数组上做无锁读取：条目以
    /// 原子方式发布，且在 unregister 清槽之前绝不复用，
    /// 因此陈旧的指针读取至多在下次轮询时被重新检查。
    ///
    /// 快路径：没有已注册 App 即不可能存在连接，
    /// 常见的单 App 情形在首个存活槽位即退出，而无需扫描
    /// 全部 1024 个槽位。countConns() 是廉价的原子减运算，因此
    /// 每次 IO worker 轮询是 O(活跃 app 数) 而非 O(槽位总数)。
    pub fn anyActiveConnections(self: *AppStackManager) bool {
        if (self.active_apps_count.load(.acquire) == 0) return false;
        var app_id: u32 = 0;
        while (app_id < self.app_contexts.len) : (app_id += 1) {
            const ctx = @atomicLoad(?*AppContext, &self.app_contexts[app_id], .acquire) orelse continue;
            const runtime = ctx.stack_runtime;
            if (!runtime.isRunning()) continue;
            if (runtime.sessionTable().countConns() != 0) return true;
            var shard_idx: usize = 0;
            while (shard_idx < runtime.shardCount()) : (shard_idx += 1) {
                if (runtime.shardSessionTable(shard_idx).countConns() != 0) return true;
            }
        }
        return false;
    }

    pub fn debugAppRuntimeSnapshot(self: *AppStackManager, out: []runtime_debug_mod.DebugAppRuntimeInfo) runtime_debug_mod.DebugAppRuntimeSnapshot {
        self.lock.lock();
        defer self.lock.unlock();
        const total_count = self.apps.count();
        var copied_count: usize = 0;
        var it = self.apps.valueIterator();
        while (it.next()) |ctx_ptr| {
            if (copied_count >= out.len) continue;
            const ctx = ctx_ptr.*;
            var info = runtime_debug_mod.DebugAppRuntimeInfo{
                .app_id = ctx.app_id,
                .runtime_slot = ctx.stack_runtime.runtime_id,
                .generation = ctx.stack_runtime.generation,
                .running = ctx.stack_runtime.isRunning(),
                .ingress_running = ctx.is_running.load(.acquire),
                .port_count = ctx.ports.items.len,
                .ingress_depth = ctx.ingress_queue.len(),
                .completion_depth = ctx.completion_queue.len(),
                .runtime_data_depth = ctx.runtime_data_queue.len(),
                .runtime_release_depth = ctx.runtime_release_queue.len(),
                .pending_accept_depth = blk: {
                    var total = ctx.pending_accept_queue.len();
                    for (ctx.shard_accept_queues) |saq| {
                        total += saq.queue.len();
                    }
                    break :blk total;
                },
                .deferred_completion = ctx.hasDeferredCompletion(),
                .app_runtime_io_lane_count = ctx.stack_runtime.backendLaneCount(),
                .rx_adoptions = ctx.stack_runtime.rxAdoptions(),
                .failure_reason = ctx.failureReason(),
            };
            const spsc = ctx.stack_runtime.rxSpscAccounting();
            info.rx_spsc_reserve_ok = spsc.reserve_ok;
            info.rx_spsc_reserve_fail = spsc.reserve_fail;
            info.rx_spsc_commit_ok = spsc.commit_ok;
            info.rx_spsc_commit_fail = spsc.commit_fail;
            info.rx_spsc_source_detach = spsc.source_detach;
            info.rx_spsc_target_consume = spsc.target_consume;
            info.rx_spsc_reserved = spsc.reserved;
            info.rx_spsc_committed = spsc.committed;
            info.rx_spsc_canceled = spsc.canceled;
            info.rx_spsc_pending = spsc.pending;
            var lane_diag: [runtime_debug_mod.DebugAppRuntimeInfo.MAX_PHYSICAL_OWNERS]@import("app_runtime_lanes.zig").AppRuntimeBackendBindings.SpscLaneDiagnostic = undefined;
            const lane_snapshot = ctx.stack_runtime.copyRxSpscDiagnostics(lane_diag[0..]);
            info.rx_spsc_lane_count = lane_snapshot.lane_count;
            info.rx_spsc_ready_lane_count = lane_snapshot.ready_lane_count;
            info.rx_spsc_total_depth = lane_snapshot.total_depth;
            info.rx_spsc_max_depth = lane_snapshot.max_depth;
            info.rx_spsc_total_pops = lane_snapshot.total_pops;
            info.rx_spsc_schedule_rounds = lane_snapshot.schedule_rounds;
            info.rx_spsc_scheduled_picks = lane_snapshot.scheduled_picks;
            info.rx_spsc_rotated_picks = lane_snapshot.rotated_picks;
            info.rx_spsc_max_ready_wait_rounds = lane_snapshot.max_ready_wait_rounds;
            info.rx_spsc_ready_wait_violations = lane_snapshot.ready_wait_violations;
            const lane_count = @min(lane_snapshot.lane_count, info.rx_spsc_lane_queue_ids.len);
            for (lane_diag[0..lane_count], 0..) |lane, lane_index| {
                info.rx_spsc_lane_queue_ids[lane_index] = lane.queue_id;
                info.rx_spsc_lane_depths[lane_index] = lane.depth;
                info.rx_spsc_lane_capacities[lane_index] = lane.capacity;
                info.rx_spsc_lane_pops[lane_index] = lane.pops;
                info.rx_spsc_lane_max_depths[lane_index] = lane.max_depth;
            }
            const protocol_stats = ctx.stack_runtime.protocolStatsFast();
            info.protocol_rx_frames = protocol_stats.rx_frames;
            info.protocol_tx_frames = protocol_stats.tx_frames;
            info.protocol_tcp_segments = protocol_stats.tcp_segments;
            info.protocol_stage_rx_tcp_payload = protocol_stats.stage_rx_tcp_payload;
            info.protocol_dropped_frames = protocol_stats.dropped_frames;
            info.protocol_rx_dropped_unsupported_proto = protocol_stats.rx_dropped_unsupported_proto;
            info.protocol_rx_dropped_invalid_frame = protocol_stats.rx_dropped_invalid_frame;
            info.protocol_rx_dropped_checksum_fail = protocol_stats.rx_dropped_checksum_fail;
            info.protocol_tx_dropped_queue_full = protocol_stats.tx_dropped_queue_full;
            info.protocol_rx_dropped_batch_fail = protocol_stats.rx_dropped_batch_fail;
            info.protocol_rx_dropped_frame_fail = protocol_stats.rx_dropped_frame_fail;
            info.protocol_rx_dropped_udp_deliver = protocol_stats.rx_dropped_udp_deliver;
            info.protocol_listener_lookup_hits = protocol_stats.listener_lookup_hits;
            info.protocol_listener_lookup_misses = protocol_stats.listener_lookup_misses;
            info.protocol_session_lookup_hits = protocol_stats.session_lookup_hits;
            info.protocol_session_lookup_misses = protocol_stats.session_lookup_misses;
            info.protocol_stage_rx_tcp_input = protocol_stats.stage_rx_tcp_input;
            info.protocol_stage_rx_tcp_syn = protocol_stats.stage_rx_tcp_syn;
            info.protocol_stage_tx_push_ok = protocol_stats.stage_tx_ring_push_ok;
            info.protocol_stage_tx_push_fail = protocol_stats.stage_tx_ring_push_fail;
            info.protocol_tcp_flow_cache_hits = protocol_stats.tcp_flow_cache_hits;
            info.protocol_tcp_flow_cache_misses = protocol_stats.tcp_flow_cache_misses;
            info.protocol_tcp_flow_cache_cross_shard_drops = protocol_stats.tcp_flow_cache_cross_shard_drops;
            info.protocol_tcp_rx_unknown_data_drops = protocol_stats.tcp_rx_unknown_data_drops;
            info.protocol_tcp_last_flow_hits = protocol_stats.tcp_last_flow_hits;
            info.protocol_stage_tx_push_fail = protocol_stats.stage_tx_ring_push_fail;
            info.protocol_event_queue_depth = protocol_stats.event_queue_depth;
            info.protocol_event_queue_dropped = protocol_stats.event_queue_dropped;
            info.protocol_tx_ring_depth = protocol_stats.tx_ring_depth;
            // App 数据投递信号（UDS server 实际交付给 App 的事件计数）
            info.path_event_recv_ready = ctx.path_event_recv_ready.load(.monotonic);
            info.path_event_accept_ready = ctx.path_event_accept_ready.load(.monotonic);
            const lock_diag = ctx.stack_runtime.protocolLockDiagnostics();
            info.protocol_lock_sampled_acquires = lock_diag.sampled_acquires;
            info.protocol_lock_contended_acquires = lock_diag.contended_acquires;
            info.protocol_lock_wait_ns = lock_diag.wait_ns;
            info.protocol_lock_sampled_holds = lock_diag.sampled_holds;
            info.protocol_lock_hold_ns = lock_diag.hold_ns;
            info.protocol_lock_by_caller = lock_diag.by_caller;
            info.protocol_lock_hold_unattributed = lock_diag.hold_unattributed;
            const command_diag = ctx.stack_runtime.protocolCommandDiagnostics();
            info.protocol_commands_enqueued = command_diag.enqueued;
            info.protocol_commands_executed = command_diag.executed;
            info.protocol_commands_rejected = command_diag.rejected;
            info.protocol_send_batch_commands = command_diag.send_batch_commands;
            info.protocol_send_batch_items = command_diag.send_batch_items;
            info.worker_rounds = ctx.worker_rounds.load(.monotonic);
            info.worker_busy_rounds = ctx.worker_busy_rounds.load(.monotonic);
            info.worker_idle_rounds = ctx.worker_idle_rounds.load(.monotonic);
            info.worker_typed_items = ctx.worker_typed_items.load(.monotonic);
            info.worker_raw_items = ctx.worker_raw_items.load(.monotonic);
            info.worker_drive_calls = ctx.worker_drive_calls.load(.monotonic);
            info.worker_effective_drive_calls = ctx.worker_effective_drive_calls.load(.monotonic);
            info.worker_timer_late_max_ns = ctx.worker_timer_late_max_ns.load(.monotonic);
            info.worker_rx_budget_yields = ctx.worker_rx_budget_yields.load(.monotonic);
            info.worker_route_budget_yields = ctx.worker_route_budget_yields.load(.monotonic);
            info.worker_event_pressure_yields = ctx.worker_event_pressure_yields.load(.monotonic);
            info.worker_rx_ns = ctx.worker_rx_ns.load(.monotonic);
            info.worker_route_ns = ctx.worker_route_ns.load(.monotonic);
            info.worker_drive_ns = ctx.worker_drive_ns.load(.monotonic);
            info.worker_reclaim_ns = ctx.worker_reclaim_ns.load(.monotonic);
            info.worker_tx_ns = ctx.worker_tx_ns.load(.monotonic);
            info.worker_pull_rounds = ctx.worker_pull_rounds.load(.monotonic);
            info.worker_pull_empty_rounds = ctx.worker_pull_empty_rounds.load(.monotonic);
            info.worker_pull_nonempty_rounds = ctx.worker_pull_nonempty_rounds.load(.monotonic);
            info.worker_pull_lane_scans = ctx.worker_pull_lane_scans.load(.monotonic);
            info.worker_pull_items = ctx.worker_pull_items.load(.monotonic);
            info.worker_pull_wait_ns = ctx.worker_pull_wait_ns.load(.monotonic);
            // Pull-only RX has no per-descriptor wake path. Every committed SPSC
            // descriptor therefore represents one suppressed wake without a
            // second producer-side atomic counter.
            info.worker_pull_wake_suppressed = spsc.commit_ok;
            info.direct_tx_consumed = ctx.direct_tx_consumed.load(.monotonic);
            info.direct_tx_bytes = ctx.direct_tx_bytes.load(.monotonic);
            info.direct_tx_dropped = ctx.direct_tx_dropped.load(.monotonic);
            info.direct_tx_retries = ctx.direct_tx_retries.load(.monotonic);
            info.direct_tx_lane_age_ns_sum = ctx.direct_tx_lane_age_ns_sum.load(.monotonic);
            info.direct_tx_lane_age_ns_max = ctx.direct_tx_lane_age_ns_max.load(.monotonic);
            info.direct_tx_send_ns_sum = ctx.direct_tx_send_ns_sum.load(.monotonic);
            info.direct_tx_send_ns_max = ctx.direct_tx_send_ns_max.load(.monotonic);
            info.direct_tx_budget_yields = ctx.direct_tx_budget_yields.load(.monotonic);
            info.direct_tx_pending_full = ctx.direct_tx_pending_full.load(.monotonic);
            for (ctx.stack_runtime.app_shards) |*shard| {
                info.direct_tx_pending_max = @max(info.direct_tx_pending_max, shard.direct_pending_high_water);
            }
            for (&ctx.rx_buf_cache_counters) |*c| {
                info.rx_buf_cache_local_hits += c.local_hits.load(.monotonic);
                info.rx_buf_cache_refill_batches += c.refill_batches.load(.monotonic);
                info.rx_buf_cache_refill_starvation += c.refill_starvation.load(.monotonic);
                info.rx_buf_cache_remote_return_batches += c.remote_return_batches.load(.monotonic);
                info.rx_buf_cache_remote_return_buffers += c.remote_return_buffers.load(.monotonic);
                info.rx_buf_cache_occupancy_max = @max(info.rx_buf_cache_occupancy_max, c.occupancy_max.load(.monotonic));
            }
            const diag_now_ns = @import("../core/runtime_tx.zig").monotonicNowNs();
            const shard_diag_count = @min(ctx.stack_runtime.app_shards.len, runtime_debug_mod.APP_SHARD_DIAG_BUCKETS);
            for (0..shard_diag_count) |shard_index| {
                const shard = &ctx.stack_runtime.app_shards[shard_index];
                const conflict = shard.protocol.context.executionConflictDiag();
                info.exec_owner_busy_shards[shard_index] = conflict.owner_busy_total;
                info.exec_owner_busy_total +%= conflict.owner_busy_total;
                info.exec_owner_mismatch_total +%= conflict.owner_mismatch_total;
                info.exec_mode_mismatch_total +%= conflict.mode_mismatch_total;
                info.lock_without_owner_total +%= conflict.lock_without_owner_total;
                if (conflict.last_busy_callsite != 0) {
                    info.exec_last_busy_callsite = conflict.last_busy_callsite;
                    info.exec_last_busy_entry = conflict.last_busy_entry;
                    info.exec_last_busy_other_thread = conflict.last_busy_other_thread;
                    info.exec_last_busy_this_thread = conflict.last_busy_this_thread;
                }
                if (conflict.last_lock_without_owner_callsite != 0) {
                    info.last_lock_without_owner_callsite = conflict.last_lock_without_owner_callsite;
                    info.last_lock_without_owner_role = conflict.last_lock_without_owner_role;
                }
                for (0..runtime_debug_mod.LOCK_CALLER_ROLES) |role| {
                    info.lock_without_owner_by_role[role] +%= conflict.lock_without_owner_by_role[role];
                }
                const drain_busy = ctx.drain_busy_shard[shard_index].load(.monotonic);
                info.drain_busy_shards[shard_index] = drain_busy;
                info.drain_busy_total +%= drain_busy;
                const backlog = ctx.stack_runtime.shardRxBacklog(shard_index);
                info.rx_backlog_total +%= backlog;
                if (backlog > info.rx_backlog_max_shard) info.rx_backlog_max_shard = backlog;
            }
            info.runtime_rx_event_depth = ctx.runtimeRxEventDepth();
            info.rx_ring_age_max_ns = ctx.stack_runtime.rx_ring_age_max_ns.load(.monotonic);
            info.rx_ring_age_samples = ctx.stack_runtime.rx_ring_age_samples.load(.monotonic);
            const tx_obs = ctx.txObservability(diag_now_ns);
            info.tx_retry_count = tx_obs.tx_retry_count;
            info.tx_retry_exhausted = tx_obs.tx_retry_exhausted;
            info.tx_retry_stall_rounds = tx_obs.tx_retry_stall_rounds;
            info.tx_retry_oldest_age_ns = tx_obs.tx_retry_oldest_age_ns;
            info.lent_async_pending = tx_obs.lent_async_pending;
            info.lent_gate_backpressure = tx_obs.lent_gate_backpressure;
            info.lent_slot_backpressure = tx_obs.lent_slot_backpressure;
            info.lent_submitted_batches = tx_obs.lent_submitted_batches;
            info.lent_reaped_batches = tx_obs.lent_reaped_batches;
            info.lent_oldest_inflight_ns = tx_obs.lent_oldest_inflight_ns;
            info.lent_inflight_bytes = tx_obs.lent_inflight_bytes;
            info.physical_owner_count = ctx.stack_runtime.copyBackendDiagnostics(
                info.physical_owner_queue_ids[0..],
                info.physical_owner_ids[0..],
            );
            out[copied_count] = info;
            copied_count += 1;
        }
        return .{ .copied_count = copied_count, .total_count = total_count };
    }

    /// 复制每个存活 App Runtime 的有界、纯值快照。
    /// 物理 owner 字段是队列/owner 身份，绝不是 AppRuntimeIo 或
    /// AppContext 指针。
    pub fn debugAppRuntimes(self: *AppStackManager, out: []runtime_debug_mod.DebugAppRuntimeInfo) usize {
        return self.debugAppRuntimeSnapshot(out).copied_count;
    }
};

// AppStackManager 的全局单例。把大型路由表保留在堆上；
// 从此访问器按值返回或赋值它，可能在任何 AppRuntime 测试开始前
// 就撑爆 worker/测试栈。该锁同时覆盖
// 初始化与发布，使两个 worker 绝不会创建
// 互相竞争的注册表或路由投影。
var g_app_stack_manager: std.atomic.Value(?*AppStackManager) = std.atomic.Value(?*AppStackManager).init(null);
var g_app_stack_manager_init_lock: Mutex = .{};

pub fn getAppStackManager() *AppStackManager {
    if (g_app_stack_manager.load(.acquire)) |manager| return manager;
    g_app_stack_manager_init_lock.lock();
    defer g_app_stack_manager_init_lock.unlock();
    if (g_app_stack_manager.load(.acquire)) |manager| return manager;
    // panic-proof：进程级全局注册表没有其背书分配就无法运作；在 init 时快速失败。
    const manager = std.heap.c_allocator.create(AppStackManager) catch @panic("failed to allocate global AppStackManager");
    manager.initInPlace(std.heap.c_allocator);
    g_app_stack_manager.store(manager, .release);
    return manager;
}
