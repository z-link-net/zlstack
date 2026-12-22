//! 管理面服务器：UDS/HTTP 命令路由、快照渲染与生命周期管理。
const std = @import("std");
const config_access = @import("../config_access.zig");
const os_paths = @import("../common/os_paths.zig");
const zabi = @import("zlstack_abi");
const builtin = @import("builtin");
const runtime = @import("../runtime/core/init.zig");
const stats_mod = @import("stats.zig");
const config_mod = @import("../config.zig");
const os_compat = @import("../common/os_compat.zig");
const writer_mod = @import("mgmt_writer.zig");
const trace_mod = @import("trace.zig");
const capacity_model = @import("capacity_model.zig");
const version_mod = @import("../common/version.zig");
const lock_metrics = @import("../runtime/core/protocol_lock_metrics.zig");
const uds_state = @import("../ipc/uds/state.zig");
const uds_app = @import("../ipc/uds/app.zig");
const shm_pool_mod = @import("zlstack_abi").shm_pool;
const swallowed = @import("../common/swallowed.zig");

var mgmt_thread: ?std.Thread = null;
/// 仅保护 `mgmt_thread`。句柄在锁内交换，而
/// `join`/unlink 在锁外进行，因此缓慢关闭不会阻塞 `start`。
var mgmt_lock: std.atomic.Mutex = .unlocked;
/// 由 owner 线程设置，服务器线程每轮循环轮询。
var should_stop = std.atomic.Value(bool).init(false);

fn lockMgmt() void {
    var spins: usize = 0;
    while (!mgmt_lock.tryLock()) {
        spins += 1;
        if (spins < 256) {
            std.atomic.spinLoopHint();
        } else {
            std.Thread.yield() catch {
                swallowed.note(.thread_yield);
            };
            spins = 0;
        }
    }
}

pub const SocketSnapshot = struct {
    local_ip: u32,
    remote_ip: u32,
    local_port: u16,
    remote_port: u16,
    state: u8,
    proto: u8,
    pad: [2]u8 = undefined,
};

pub fn start() !void {
    lockMgmt();
    defer mgmt_lock.unlock();
    if (mgmt_thread != null) return;
    should_stop.store(false, .release);
    mgmt_thread = try std.Thread.spawn(.{}, runServer, .{});
}

pub fn stop() void {
    lockMgmt();
    should_stop.store(true, .release);
    const thread = mgmt_thread;
    mgmt_thread = null;
    mgmt_lock.unlock();

    // 从未启动管理服务器的调用方不拥有其
    // socket 路径。尤其测试/运行时拆除不得 unlink
    // 另一个独立运行守护进程的管理端点。
    const t = thread orelse return;
    t.join();
    // 绝不要仅为 unlink 一个 socket 路径而初始化运行时。若
    // 运行时从未启动，则回退到已加载的全局配置。
    const path = if (runtime.getOrNull()) |rt| rt.config.mgmt_path else config_access.get().mgmt_path;
    var path_buf: [256:0]u8 = undefined;
    if (path.len < path_buf.len) {
        @memcpy(path_buf[0..path.len], path);
        path_buf[path.len] = 0;
        _ = std.os.linux.unlink(path_buf[0..path.len :0].ptr);
    }
}

fn runServer() void {
    // 管理面在空闲模式下必须保持可用，因此读取
    // 已加载的全局配置，而不强制初始化运行时。
    const cfg = config_access.get();

    const sfd: i32 = os_compat.net.listenUnix(cfg.mgmt_path) catch |err| blk: {
        std.log.err("mgmt_api: failed to listen on {s}: {any}", .{ cfg.mgmt_path, err });
        break :blk -1;
    };
    defer if (sfd >= 0) os_compat.fs.close(sfd);

    // 测试必须保持隔离：绑定宿主端口会在真实
    // zlstackd 占用 9100 时失败，从而因环境原因
    // 让严格的 log.err 门禁变红。mgmt UDS 面仍可用。
    const http_sfd: i32 = if (cfg.prometheus_enabled and !builtin.is_test) blk: {
        const port = cfg.prometheus_port;
        break :blk os_compat.net.listenTcpOn(cfg.prometheus_bind, port) catch |err| {
            // fail-closed：不要静默漂移到另一个端口，否则
            // 监控会持续抓取一个已死的端点而不自知。
            std.log.err("mgmt_api: prometheus listen on {s}:{d} failed: {any} (skipping)", .{ cfg.prometheus_bind, port, err });
            break :blk -1;
        };
    } else -1;
    defer if (http_sfd >= 0) os_compat.fs.close(http_sfd);

    os_compat.fs.makeDirAbsolute(cfg.proc_path) catch {
        swallowed.note(.mgmt_io);
    };

    var last_export_ms = os_compat.time.milliTimestamp();

    while (!should_stop.load(.acquire)) {
        var poll_fds: [2]std.os.linux.pollfd = undefined;
        var pcount: usize = 0;
        var sfd_idx: ?usize = null;
        var http_idx: ?usize = null;

        if (sfd >= 0) {
            sfd_idx = pcount;
            poll_fds[pcount] = .{
                .fd = sfd,
                .events = std.os.linux.POLL.IN,
                .revents = 0,
            };
            pcount += 1;
        }

        if (http_sfd >= 0) {
            http_idx = pcount;
            poll_fds[pcount] = .{
                .fd = http_sfd,
                .events = std.os.linux.POLL.IN,
                .revents = 0,
            };
            pcount += 1;
        }

        if (pcount == 0) {
            os_compat.time.sleepMs(config_access.get().mgmt_idle_sleep_ms);
            continue;
        }

        const ready_count = std.os.linux.poll(&poll_fds, @intCast(pcount), @intCast(config_access.get().mgmt_poll_timeout_ms));

        const now = os_compat.time.milliTimestamp();
        if (now - last_export_ms >= config_access.get().mgmt_export_interval_ms) {
            if (runtime.getOrNull()) |rt| updateProcFiles(rt);
            last_export_ms = now;
        }

        if (ready_count > 0) {
            if (sfd_idx) |idx| {
                if ((poll_fds[idx].revents & std.os.linux.POLL.IN) != 0) {
                    var client_addr: std.os.linux.sockaddr = undefined;
                    var client_addr_len: std.os.linux.socklen_t = @sizeOf(std.os.linux.sockaddr);
                    const cfd_rc = std.os.linux.accept(sfd, &client_addr, &client_addr_len);
                    const cfd: i32 = @intCast(cfd_rc);
                    if (cfd >= 0) {
                        handleConnection(cfd);
                    }
                }
            }

            if (http_idx) |idx| {
                if ((poll_fds[idx].revents & std.os.linux.POLL.IN) != 0) {
                    var client_addr: std.os.linux.sockaddr = undefined;
                    var client_addr_len: std.os.linux.socklen_t = @sizeOf(std.os.linux.sockaddr);
                    const cfd_rc = std.os.linux.accept(http_sfd, &client_addr, &client_addr_len);
                    const cfd: i32 = @intCast(cfd_rc);
                    if (cfd >= 0) {
                        handleHttpConnection(cfd);
                    }
                }
            }
        }
    }
}

fn handleHttpConnection(fd: i32) void {
    defer os_compat.fs.close(fd);
    var buf: [1024]u8 = undefined;
    const read_rc = std.os.linux.read(fd, &buf, buf.len);
    // linux.read 的错误以 errno 编码的 usize 返回，`<= 0` 拦不住（惯例同 umem.zig）；
    // 并限幅到 buf 容量，避免巨大错误值直接入切片。
    if (std.os.linux.errno(read_rc) != .SUCCESS) return;
    if (read_rc == 0) return; // EOF：无数据
    const bytes_read: usize = @min(read_rc, buf.len);

    const req_str = buf[0..bytes_read];
    const is_metrics = std.mem.startsWith(u8, req_str, "GET /metrics") or std.mem.startsWith(u8, req_str, "GET / ");
    const is_health = std.mem.startsWith(u8, req_str, "GET /healthz") or std.mem.startsWith(u8, req_str, "GET /readyz");

    const mgmt_rt = runtime.getOrNull();
    if (mgmt_rt) |rt| rt.refreshAggregatedStats();

    var response = std.Io.Writer.Allocating.init(std.heap.page_allocator);
    defer response.deinit();
    const writer = &response.writer;

    if (is_metrics) {
        writer.writeAll("HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nConnection: close\r\n\r\n") catch {
            swallowed.note(.mgmt_io);
        };
        if (mgmt_rt != null) {
            writer_mod.writePrometheusText(writer);
        } else {
            writer.writeAll("# runtime not initialized; waiting for first App registration\nzlstack_runtime_initialized 0\n") catch {
                swallowed.note(.mgmt_io);
            };
        }
    } else if (is_health) {
        writer.writeAll("HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 3\r\nConnection: close\r\n\r\nOK\n") catch {
            swallowed.note(.mgmt_io);
        };
    } else {
        writer.writeAll("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n") catch {
            swallowed.note(.mgmt_io);
        };
    }

    writeAllReliable(fd, response.written()) catch {
        swallowed.note(.mgmt_io);
    };
}

/// 由进程全局计数器支撑、在运行时（及其分片状态）
/// 存在之前就有效的子命令。其他一切都需要活跃运行时。
fn isRuntimeFreeSubcommand(sub: []const u8) bool {
    const static_subs = [_][]const u8{
        "stats",      "trace",     "flow",       "queue",             "batch",
        "wakeup",     "flow-json", "queue-json", "batch-json",        "wakeup-json",
        "prometheus", "metrics",   "fd",         "app-resource-json",
    };
    for (static_subs) |candidate| {
        if (std.mem.eql(u8, sub, candidate)) return true;
    }
    return false;
}

fn writeListeners(writer: anytype, rt: *runtime.StackRuntime) void {
    // 归因入口标注（立项 20261106 特性二）：mgmt 命令线程的 `show listeners` 计入 mgmt 角色。
    const prev_caller = lock_metrics.enterCaller(.mgmt);
    defer lock_metrics.exitCaller(prev_caller);
    writer.writeAll("ID WORKER PORT ACTIVE ZLINK_BOUND BACKEND_BOUND XSKMAP_READY INGRESS_READY LAST_ERROR\n") catch {
        swallowed.note(.mgmt_io);
    };
    for (rt.shards) |*shard| {
        var l_iter = shard.sessionTable().listener_in_use.iterator(.{});
        while (l_iter.next()) |idx| {
            const l = &shard.sessionTable().listeners[idx];
            writer.print("{d} {d} {d} {any} {any} {any} {any} {any} {any}\n", .{
                l.id,                                 l.worker,                            l.port,                            l.active,
                l.runtime_state.zlink_listener_bound, l.runtime_state.backend_queue_bound, l.runtime_state.xskmap_registered, l.runtime_state.ingress_ready,
                l.runtime_state.last_error,
            }) catch {
                swallowed.note(.mgmt_io);
            };
        }
    }
    const app_mgr = runtime.app_context.getAppStackManager();
    var live_apps: [16]*runtime.app_context.AppContext = undefined;
    var live_count: usize = 0;
    {
        app_mgr.lock.lock();
        defer app_mgr.lock.unlock();
        var it = app_mgr.apps.valueIterator();
        while (it.next()) |ctx_ptr| {
            if (live_count < live_apps.len) {
                live_apps[live_count] = ctx_ptr.*;
                live_count += 1;
            }
        }
    }
    for (live_apps[0..live_count]) |ctx| {
        if (!ctx.retainIngress()) continue;
        defer ctx.releaseIngress();
        for (ctx.stack_runtime.app_shards) |*ashard| {
            ashard.protocol.lockProtocol();
            defer ashard.protocol.unlockProtocol();
            var l_iter = ashard.protocol.context.sessions.listener_in_use.iterator(.{});
            while (l_iter.next()) |idx| {
                const l = &ashard.protocol.context.sessions.listeners[idx];
                writer.print("{d} {d} {d} {any} {any} {any} {any} {any} {any}\n", .{
                    l.id,                                 ashard.shard_index,                  l.port,                            l.active,
                    l.runtime_state.zlink_listener_bound, l.runtime_state.backend_queue_bound, l.runtime_state.xskmap_registered, l.runtime_state.ingress_ready,
                    l.runtime_state.last_error,
                }) catch {
                    swallowed.note(.mgmt_io);
                };
            }
        }
    }
}

fn writeSockets(writer: anytype, rt: *runtime.StackRuntime, filter_tag: ?[]const u8) void {
    // 归因入口标注（立项 20261106 特性二）：mgmt 命令线程的 `show sockets` 计入 mgmt 角色。
    const prev_caller = lock_metrics.enterCaller(.mgmt);
    defer lock_metrics.exitCaller(prev_caller);
    writer.writeAll("Netid  State      Recv-Q Send-Q Local Address:Port               Peer Address:Port                Tag\n") catch {
        swallowed.note(.mgmt_io);
    };
    for (rt.shards) |*shard| {
        var l_iter = shard.sessionTable().listener_in_use.iterator(.{});
        while (l_iter.next()) |idx| {
            const l = &shard.sessionTable().listeners[idx];
            if (filter_tag) |tag| {
                if (!std.mem.eql(u8, l.app_tag[0..l.app_tag_len], tag)) continue;
            }
            writer.print("tcp    LISTEN     0      0      {s}:{d:<5}              *:*                  {s}\n", .{
                rt.config.iface_ip, l.port, l.app_tag[0..l.app_tag_len],
            }) catch {
                swallowed.note(.mgmt_io);
            };
        }
        var c_iter = shard.sessionTable().conn_in_use.iterator(.{});
        while (c_iter.next()) |idx| {
            const c = &shard.sessionTable().conns[idx];
            var peer_addr_buf: [32]u8 = undefined;
            var peer_addr: []const u8 = "*:*";
            var state_name: []const u8 = @tagName(c.state);
            if (shard.protocolEngine()) |eng| {
                if (c.zlink_conn) |h| {
                    if (eng.getPeerName(h)) |pn| {
                        peer_addr = std.fmt.bufPrint(&peer_addr_buf, "{d}.{d}.{d}.{d}:{d}", .{
                            (pn.ip >> 24) & 0xFF, (pn.ip >> 16) & 0xFF, (pn.ip >> 8) & 0xFF, pn.ip & 0xFF,
                            pn.port,
                        }) catch "*:*";
                    } else |_| {}
                    if (eng.getTcpState(h)) |ts| {
                        state_name = @tagName(ts);
                    } else |_| {}
                }
            }
            writer.print("tcp    {s:<10} 0      0      {s}:{d:<5}              {s:<20} -\n", .{
                state_name, rt.config.iface_ip, c.local_port orelse 0, peer_addr,
            }) catch {
                swallowed.note(.mgmt_io);
            };
        }
    }
    const app_mgr = runtime.app_context.getAppStackManager();
    var live_apps: [16]*runtime.app_context.AppContext = undefined;
    var live_count: usize = 0;
    {
        app_mgr.lock.lock();
        defer app_mgr.lock.unlock();
        var it_apps = app_mgr.apps.valueIterator();
        while (it_apps.next()) |ctx_ptr| {
            if (live_count < live_apps.len) {
                live_apps[live_count] = ctx_ptr.*;
                live_count += 1;
            }
        }
    }
    for (live_apps[0..live_count]) |ctx| {
        if (!ctx.retainIngress()) continue;
        defer ctx.releaseIngress();

        var app_tag_buf: [32]u8 = undefined;
        const default_tag = std.fmt.bufPrint(&app_tag_buf, "app_{d}", .{ctx.app_id}) catch "app";

        for (ctx.ports.items) |port| {
            var tag_str: []const u8 = default_tag;
            if (ctx.stack_runtime.app_shards.len > 0) {
                const proto0 = ctx.stack_runtime.app_shards[0].protocol;
                proto0.lockProtocol();
                if (proto0.context.sessions.findListenerByPort(port)) |l_idx| {
                    const l = &proto0.context.sessions.listeners[l_idx];
                    if (l.app_tag_len > 0) {
                        tag_str = l.app_tag[0..l.app_tag_len];
                    }
                }
                proto0.unlockProtocol();
            }
            if (filter_tag) |tag| {
                if (!std.mem.eql(u8, tag_str, tag) and !std.mem.eql(u8, default_tag, tag)) continue;
            }
            writer.print("tcp    LISTEN     0      0      {s}:{d:<5}              *:*                  {s}\n", .{
                rt.config.iface_ip, port, tag_str,
            }) catch {
                swallowed.note(.mgmt_io);
            };
        }

        ctx.udp_control_lock.lock();
        for (ctx.udp_ports.items) |udp_port| {
            if (filter_tag) |tag| {
                if (!std.mem.eql(u8, default_tag, tag)) continue;
            }
            writer.print("udp    UNCONN     0      0      {s}:{d:<5}              *:*                  {s}\n", .{
                rt.config.iface_ip, udp_port, default_tag,
            }) catch {
                swallowed.note(.mgmt_io);
            };
        }

        ctx.udp_control_lock.unlock();

        for (ctx.stack_runtime.app_shards) |*ashard| {
            ashard.protocol.lockProtocol();
            defer ashard.protocol.unlockProtocol();
            var c_iter = ashard.protocol.context.sessions.conn_in_use.iterator(.{});
            while (c_iter.next()) |idx| {
                const c = &ashard.protocol.context.sessions.conns[idx];
                if (c.protocol == .udp and c.state == .bound) continue;
                var peer_addr_buf: [32]u8 = undefined;
                var peer_addr: []const u8 = "*:*";
                var state_name: []const u8 = @tagName(c.state);
                const proto_str: []const u8 = switch (c.protocol) {
                    .tcp => "tcp",
                    .udp => "udp",
                };
                if (ashard.protocol.context.protocolEngine()) |eng| {
                    if (c.zlink_conn) |h| {
                        if (eng.getPeerName(h)) |pn| {
                            peer_addr = std.fmt.bufPrint(&peer_addr_buf, "{d}.{d}.{d}.{d}:{d}", .{
                                (pn.ip >> 24) & 0xFF, (pn.ip >> 16) & 0xFF, (pn.ip >> 8) & 0xFF, pn.ip & 0xFF,
                                pn.port,
                            }) catch "*:*";
                        } else |_| {}
                        if (eng.getTcpState(h)) |ts| {
                            state_name = @tagName(ts);
                        } else |_| {}
                    }
                }
                if (filter_tag) |tag| {
                    if (!std.mem.eql(u8, default_tag, tag)) continue;
                }
                writer.print("{s:<6} {s:<10} 0      0      {s}:{d:<5}              {s:<20} {s}\n", .{
                    proto_str, state_name, rt.config.iface_ip, c.local_port orelse 0, peer_addr, default_tag,
                }) catch {
                    swallowed.note(.mgmt_io);
                };
            }
        }
    }
}

/// Per-shard 处理 Worker（pworker）延迟直方图：逐 IO shard 输出各阶段
/// n/avg/p50/p95/p99/max，定位单 shard 延迟热点（聚合 LATENCY_PROFILE 无法定位）。
/// 数据直读 rt.shards[].pworker_lat[]，与 observability.emitLatencyProfile 同源，
/// 只读快照（ tearing 对低频观测可接受）。
fn writeShardLatency(writer: anytype, rt: *runtime.StackRuntime) void {
    // 阶段名与 worker PW_LAT_STAGES 顺序对齐（见 observability.emitLatencyProfile）。
    const stage_names = [_][]const u8{
        "dispatch_dequeue", "ingest", "advance",
        "drain_signals",    "tx_agg", "publish",
        "shm_fwd",
    };
    for (rt.shards, 0..) |*shard, shard_index| {
        writer.print("shard[{d}] worker={d} queue={d} load={d}\n", .{
            shard_index, shard.worker_id, shard.queue_id, shard.load,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        for (shard.pworker_lat, 0..) |h, i| {
            const name = if (i < stage_names.len) stage_names[i] else "stage";
            writer.print("  {s}: n={d} avg={d}us p50={d}us p95={d}us p99={d}us max={d}us\n", .{
                name,                      h.count,                   h.avgNs() / 1000,
                h.percentile(0.50) / 1000, h.percentile(0.95) / 1000, h.percentile(0.99) / 1000,
                h.maxBucketNs() / 1000,
            }) catch {
                swallowed.note(.mgmt_io);
            };
        }
    }
}

/// 扫描 /proc/self/fd 计数当前打开 fd 数。用裸 getdents64 手动解析 linux_dirent64
/// 固定字段偏移（ino:0 off:8 reclen:16 type:18 name:19），避免 extern struct 对齐陷阱。
/// 仅计数名首字符为十进制数字的项，自然排除 "."/".."。
fn countOpenFds() usize {
    const fd_rc = std.os.linux.open(os_paths.proc_self_fd, .{ .ACCMODE = .RDONLY }, 0);
    if (std.os.linux.errno(fd_rc) != .SUCCESS) return 0;
    const dir_fd: i32 = @intCast(fd_rc);
    defer _ = std.os.linux.close(dir_fd);

    var count: usize = 0;
    var buf: [4096]u8 align(8) = undefined;
    while (true) {
        const n = std.os.linux.getdents64(dir_fd, @ptrCast(&buf), buf.len);
        if (std.os.linux.errno(n) != .SUCCESS) break;
        const cnt: usize = @intCast(n);
        if (cnt == 0) break;
        var pos: usize = 0;
        while (pos + 19 <= cnt) {
            const reclen: usize = std.mem.readInt(u16, buf[pos + 16 .. pos + 18][0..2], .little);
            if (reclen < 19 or pos + reclen > cnt) break; // 损坏保护
            const name = buf[pos + 19 .. pos + reclen];
            if (name.len > 0 and std.ascii.isDigit(name[0])) count += 1;
            pos += reclen;
        }
    }
    return count;
}

/// FD 水位：统计进程当前打开 fd 数（/proc/self/fd 扫描）并与 RLIMIT_NOFILE
/// 软/硬限比较，输出用量百分比与分级告警（>=80% warn，>=95% critical），
/// 及早暴露 eventfd/socket/lend fd 泄漏。进程级指标，runtime 未建立也可查。
fn writeFdWatermark(writer: anytype) void {
    const cur_fd: usize = countOpenFds();

    var lim = std.os.linux.rlimit{ .cur = 0, .max = 0 };
    _ = std.os.linux.getrlimit(.NOFILE, &lim);
    const unlimited: u64 = std.math.maxInt(u64);
    const soft: usize = if (lim.cur >= unlimited) 0 else @intCast(lim.cur);
    const hard: usize = if (lim.max >= unlimited) 0 else @intCast(lim.max);
    const pct: u64 = if (soft > 0) (cur_fd * 100) / soft else 0;
    const level: []const u8 = if (soft != 0 and pct >= 95) "critical" else if (soft != 0 and pct >= 80) "warn" else "ok";

    writer.print("fd_open={d}\nfd_soft_limit={d}\nfd_hard_limit={d}\nfd_usage_pct={d}\nfd_watermark_level={s}\n", .{
        cur_fd, soft, hard, pct, level,
    }) catch {
        swallowed.note(.mgmt_io);
    };
}

fn handleConnection(fd: i32) void {
    defer os_compat.fs.close(fd);
    if (!os_compat.net.peerSameUid(fd)) {
        std.log.warn("mgmt_api: rejected UDS peer with different uid fd={}", .{fd});
        return;
    }
    var buf: [1024]u8 = undefined;
    const read_rc = std.os.linux.read(fd, &buf, buf.len);
    // errno 编码错误同 handleHttpConnection：先解码再限幅。
    if (std.os.linux.errno(read_rc) != .SUCCESS) return;
    if (read_rc == 0) return;
    const bytes_read: usize = @min(read_rc, buf.len);

    const full_cmd = std.mem.trim(u8, buf[0..bytes_read], " \r\n");

    // 支持通过 Unix 套接字直接进行 HTTP GET 探测 (如 curl --unix-socket)
    if (std.mem.startsWith(u8, full_cmd, "GET /metrics") or std.mem.startsWith(u8, full_cmd, "GET / ")) {
        var response = std.Io.Writer.Allocating.init(std.heap.page_allocator);
        defer response.deinit();
        const writer = &response.writer;
        writer.writeAll("HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nConnection: close\r\n\r\n") catch {
            swallowed.note(.mgmt_io);
        };
        if (runtime.getOrNull()) |rt| {
            rt.refreshAggregatedStats();
            writer_mod.writePrometheusText(writer);
        } else {
            writer.writeAll("# runtime not initialized; waiting for first App registration\nzlstack_runtime_initialized 0\n") catch {
                swallowed.note(.mgmt_io);
            };
        }
        writeAllReliable(fd, response.written()) catch {
            swallowed.note(.mgmt_io);
        };
        return;
    } else if (std.mem.startsWith(u8, full_cmd, "GET /healthz") or std.mem.startsWith(u8, full_cmd, "GET /readyz")) {
        writeAllReliable(fd, "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 3\r\nConnection: close\r\n\r\nOK\n") catch {
            swallowed.note(.mgmt_io);
        };
        return;
    }

    var it = std.mem.tokenizeAny(u8, full_cmd, " ");
    const cmd = it.next() orelse return;

    // 在首次 App 注册拉起运行时之前，
    // 运行时视图不可用。静态计数器在空闲模式下仍可工作。
    var peek = it;
    if (std.mem.eql(u8, cmd, "show")) {
        const sub = peek.next() orelse "help";
        if (runtime.getOrNull() == null and !isRuntimeFreeSubcommand(sub)) {
            writeAllReliable(fd, "runtime not initialized; waiting for first App registration\n") catch {
                swallowed.note(.mgmt_io);
            };
            return;
        }
    }

    const mgmt_rt = runtime.getOrNull();
    if (mgmt_rt) |rt| rt.refreshAggregatedStats();

    var response = std.Io.Writer.Allocating.init(std.heap.page_allocator);
    defer response.deinit();
    const writer = &response.writer;

    // 命令组各自委派给专用路由函数，handleConnection 只做请求读取与分发。
    if (std.mem.eql(u8, cmd, "show")) {
        routeShow(writer, &it, mgmt_rt);
    } else if (std.mem.eql(u8, cmd, "log")) {
        routeLog(writer, &it);
    } else if (std.mem.eql(u8, cmd, "mirror")) {
        routeMirror(writer, &it);
    } else if (std.mem.eql(u8, cmd, "sysctl")) {
        routeSysctl(writer, &it);
    }

    writeAllReliable(fd, response.written()) catch {
        swallowed.note(.mgmt_io);
    };
}

/// `show <sub>` 命令族：按子命令委派到对应 writer 输出。每个子命令的语义与原
/// handleConnection 内联分支逐字一致（含 runtime-free 子命令与需活跃 runtime 的视图）。
fn routeShow(writer: anytype, it: anytype, mgmt_rt: ?*runtime.StackRuntime) void {
    const sub = it.next() orelse "help";
    if (std.mem.eql(u8, sub, "stats")) {
        const s = stats_mod.globalStats().snapshot();
        writer.print("rx_packets={d}\ntx_packets={d}\nrx_bytes={d}\ntx_bytes={d}\nerrors={d}\n", .{
            s.rx_packets, s.tx_packets, s.rx_bytes, s.tx_bytes, s.errors,
        }) catch {
            swallowed.note(.mgmt_io);
        };
    } else if (std.mem.eql(u8, sub, "trace")) {
        const m = trace_mod.getMetricsSnapshot();
        writer.print("rx_packet={d}\ndispatch={d}\nqueue_push={d}\nqueue_pop={d}\nconn_accept={d}\nhttp_begin={d}\nhttp_end={d}\ntx_push={d}\ntx_send={d}\ndrop={d}\nwakeup={d}\n", .{ m.rx_packet, m.dispatch, m.queue_push, m.queue_pop, m.conn_accept, m.http_begin, m.http_end, m.tx_push, m.tx_send, m.drop, m.wakeup }) catch {
            swallowed.note(.mgmt_io);
        };
    } else if (std.mem.eql(u8, sub, "app-runtime")) {
        if (it.next()) |format| {
            if (std.mem.eql(u8, format, "json")) {
                writeAppRuntimeJson(writer, mgmt_rt.?);
            } else {
                writeAppRuntimeText(writer, mgmt_rt.?);
            }
        } else {
            writeAppRuntimeText(writer, mgmt_rt.?);
        }
    } else if (std.mem.eql(u8, sub, "app-runtime-json")) {
        writeAppRuntimeJson(writer, mgmt_rt.?);
    } else if (std.mem.eql(u8, sub, "app-resource-json")) {
        writeAppResourceJson(writer, it);
    } else if (std.mem.eql(u8, sub, "lend-audit-json") or std.mem.eql(u8, sub, "lend-audit")) {
        writer_mod.writeLendAuditJson(writer);
    } else if (std.mem.eql(u8, sub, "io-plane")) {
        if (it.next()) |format| {
            if (std.mem.eql(u8, format, "json")) {
                writeIoPlaneJson(writer, mgmt_rt.?);
            } else {
                writeIoPlaneText(writer, mgmt_rt.?);
            }
        } else {
            writeIoPlaneText(writer, mgmt_rt.?);
        }
    } else if (std.mem.eql(u8, sub, "io-plane-json")) {
        writeIoPlaneJson(writer, mgmt_rt.?);
    } else if (std.mem.eql(u8, sub, "info")) {
        const rt = runtime.getOrInit();
        const info = rt.debugRuntime();
        // 实例身份与内核/零拷贝配置：CLI 不得自行猜测（避免“Kernel 6.8+ 零拷贝”这类硬编码结论）。
        // Version/MgmtSchema 让跨仓契约漂移可被发现：CLI 比对 schema 不一致时输出告警。
        const uts = std.posix.uname();
        writer.print(version_mod.INFO_IDENTITY_FORMAT, .{
            version_mod.ZLSTACK_VERSION,
            version_mod.MGMT_SCHEMA,
            std.mem.sliceTo(&uts.release, 0),
            std.os.linux.getpid(),
            config_access.get().zero_copy,
        }) catch {
            swallowed.note(.mgmt_io);
        };
        writer.print("Backend: {s}\nWorkers: {d}\nShards: {d}\nConns: {d}\nListeners: {d}\nPressure: configured={} production_enabled={} enabled={} reason={s}\nDetached: pending={d} adopted={d} in_flight={d} done={d} aborted={d} terminal_duplicate={d} source_unavailable={d} rebind_blocked={d}\n", .{
            @tagName(info.active_backend),    info.worker_count,                      info.shard_count,            info.conn_count,            info.listener_count,
            info.pressure_aware_configured,   info.pressure_aware_production_enabled, info.pressure_aware_enabled, info.pressure_aware_reason, info.detached_pending,
            info.detached_adopted,            info.detached_in_flight,                info.detached_done,          info.detached_aborted,      info.detached_terminal_duplicate,
            info.detached_source_unavailable, info.detached_rebind_blocked,
        }) catch {
            swallowed.note(.mgmt_io);
        };
    } else if (std.mem.eql(u8, sub, "workers") or std.mem.eql(u8, sub, "sw")) {
        const rt = runtime.getOrInit();
        writer.print("{s:<8} {s:<8} {s:<10} {s:<10} {s:<10}\n", .{ "SHARD", "QUEUE", "LOAD", "RX_PKTS", "TX_PKTS" }) catch {
            swallowed.note(.mgmt_io);
        };
        for (rt.shards) |*shard| {
            const rx = if (shard.protocolEngine()) |e| e.stats.rx_frames else 0;
            const tx = if (shard.protocolEngine()) |e| e.stats.tx_frames else 0;
            writer.print("{d:<8} {d:<8} {d:<10} {d:<10} {d:<10}\n", .{
                shard.worker_id, shard.queue_id, shard.load, rx, tx,
            }) catch {
                swallowed.note(.mgmt_io);
            };
        }
    } else if (std.mem.eql(u8, sub, "latency") or std.mem.eql(u8, sub, "lat")) {
        const rt = runtime.getOrInit();
        writeShardLatency(writer, rt);
    } else if (std.mem.eql(u8, sub, "fd")) {
        writeFdWatermark(writer);
    } else if (std.mem.eql(u8, sub, "listeners")) {
        const rt = runtime.getOrInit();
        writeListeners(writer, rt);
    } else if (std.mem.eql(u8, sub, "sockets") or std.mem.eql(u8, sub, "ss")) {
        const filter_tag = it.next();
        const rt = runtime.getOrInit();
        writeSockets(writer, rt, filter_tag);
    } else if (std.mem.eql(u8, sub, "flow")) {
        writer_mod.writeFlowText(writer);
    } else if (std.mem.eql(u8, sub, "queue")) {
        writer_mod.writeQueueText(writer);
    } else if (std.mem.eql(u8, sub, "batch")) {
        writer_mod.writeBatchText(writer);
    } else if (std.mem.eql(u8, sub, "wakeup")) {
        writer_mod.writeWakeupText(writer);
    } else if (std.mem.eql(u8, sub, "drop")) {
        writer_mod.writeDropText(writer);
    } else if (std.mem.eql(u8, sub, "stage")) {
        writer_mod.writeStageText(writer);
    } else if (std.mem.eql(u8, sub, "capacity")) {
        writeCapacityText(writer, mgmt_rt.?);
    } else if (std.mem.eql(u8, sub, "pipeline")) {
        writer_mod.writePipelineText(writer);
    } else if (std.mem.eql(u8, sub, "tx")) {
        writer_mod.writeTxText(writer);
    } else if (std.mem.eql(u8, sub, "flow-json")) {
        writer_mod.writeFlowJson(writer);
    } else if (std.mem.eql(u8, sub, "queue-json")) {
        writer_mod.writeQueueJson(writer);
    } else if (std.mem.eql(u8, sub, "batch-json")) {
        writer_mod.writeBatchJson(writer);
    } else if (std.mem.eql(u8, sub, "wakeup-json")) {
        writer_mod.writeWakeupJson(writer);
    } else if (std.mem.eql(u8, sub, "drop-json")) {
        writer_mod.writeDropJson(writer);
    } else if (std.mem.eql(u8, sub, "stage-json")) {
        writer_mod.writeStageJson(writer);
    } else if (std.mem.eql(u8, sub, "tx-json")) {
        writer_mod.writeTxJson(writer);
    } else if (std.mem.eql(u8, sub, "pipeline-json")) {
        writer_mod.writePipelineJson(writer);
    } else if (std.mem.eql(u8, sub, "capacity-json")) {
        writer_mod.writeCapacityJson(writer);
    } else if (std.mem.eql(u8, sub, "all-json")) {
        writer_mod.writeAllJson(writer);
    } else if (std.mem.eql(u8, sub, "prometheus") or std.mem.eql(u8, sub, "metrics")) {
        if (mgmt_rt != null) {
            writer_mod.writePrometheusText(writer);
        } else {
            writer.writeAll("# runtime not initialized; waiting for first App registration\nzlstack_runtime_initialized 0\n") catch {
                swallowed.note(.mgmt_io);
            };
        }
    } else if (std.mem.eql(u8, sub, "mirror")) {
        const tap_mirror = @import("tap_mirror.zig");
        const st = tap_mirror.global_tap_mirror.getStatus();
        writer.print("enabled={}\ndev_name={s}\nsample_rate={d}\nport_filter={d}\nmirrored_packets={d}\ndropped_packets={d}\nqueue_occupancy={d}\n", .{
            st.enabled,
            std.mem.sliceTo(&st.dev_name, 0),
            st.sample_rate,
            st.port_filter,
            st.mirrored_packets,
            st.dropped_packets,
            st.queue_occupancy,
        }) catch {
            swallowed.note(.mgmt_io);
        };
    }
}

/// `log set-level` 命令族。
fn routeLog(writer: anytype, it: anytype) void {
    const sub = it.next() orelse "help";
    if (std.mem.eql(u8, sub, "set-level")) {
        const level_str = it.next() orelse "info";
        const log_mod = @import("../common/log.zig");
        if (std.mem.eql(u8, level_str, "err")) log_mod.setLevel(.err) else if (std.mem.eql(u8, level_str, "warn")) log_mod.setLevel(.warn) else if (std.mem.eql(u8, level_str, "info")) log_mod.setLevel(.info) else if (std.mem.eql(u8, level_str, "debug")) log_mod.setLevel(.debug);
        writer.print("Log level set to {s}\n", .{level_str}) catch {
            swallowed.note(.mgmt_io);
        };
    }
}

// sysctl 键表与路由拆至 mgmt_sysctl.zig。
const mgmt_sysctl = @import("mgmt_sysctl.zig");
const routeSysctl = mgmt_sysctl.routeSysctl;

// mirror 命令族拆至 mgmt_mirror.zig。
const mgmt_mirror = @import("mgmt_mirror.zig");
const routeMirror = mgmt_mirror.routeMirror;

// AppRuntime 文本/JSON 与 App 资源快照拆至 mgmt_app_runtime.zig。
const mgmt_app_runtime = @import("mgmt_app_runtime.zig");
const writeAppRuntimeText = mgmt_app_runtime.writeAppRuntimeText;
const writeAppRuntimeJson = mgmt_app_runtime.writeAppRuntimeJson;
const writeAppResourceJson = mgmt_app_runtime.writeAppResourceJson;
const snapshotAppResourceByPid = mgmt_app_runtime.snapshotAppResourceByPid;
const writeAppResourceSnapshot = mgmt_app_runtime.writeAppResourceSnapshot;

fn writeIoPlaneText(writer: anytype, rt: *runtime.StackRuntime) void {
    const info = rt.debugIoPlane();
    writer.print("RUNNING QUEUES RUNTIMES FLOW_ROUTES LISTENER_ROUTES PHYSICAL_OWNER FAILURE_REASON\n{} {d} {d} {d} {d} ", .{
        info.running, info.queue_count, info.runtime_count, info.flow_route_count, info.listener_route_count,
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

fn writeIoPlaneJson(writer: anytype, rt: *runtime.StackRuntime) void {
    const info = rt.debugIoPlane();
    writer.print("{{\"running\":{},\"queue_count\":{d},\"runtime_count\":{d},\"flow_route_count\":{d},\"listener_route_count\":{d},\"failure_reason\":\"{s}\",\"physical_owners\":[", .{
        info.running, info.queue_count, info.runtime_count, info.flow_route_count, info.listener_route_count, @tagName(info.failure_reason),
    }) catch {
        swallowed.note(.mgmt_io);
    };
    for (info.physical_owner_queue_ids[0..info.physical_owner_count], 0..) |queue_id, index| {
        if (index != 0) writer.writeAll(",") catch {
            swallowed.note(.mgmt_io);
        };
        writer.print("{{\"queue_id\":{d},\"owner_id\":{d}}}", .{ queue_id, info.physical_owner_ids[index] }) catch {
            swallowed.note(.mgmt_io);
        };
    }
    writer.writeAll("]}\n") catch {
        swallowed.note(.mgmt_io);
    };
}

fn updateProcFiles(rt: *runtime.StackRuntime) void {
    // 归因入口标注（立项 20261106 特性二）：周期采样/proc 刷新计入 export 角色。
    const prev_caller = lock_metrics.enterCaller(.@"export");
    defer lock_metrics.exitCaller(prev_caller);
    if (rt.config.proc_path.len == 0) return;
    if (rt.config.proc_path.len >= 512 - 32) return;

    rt.refreshAggregatedStats();

    var buf: [16384]u8 = undefined;

    {
        const s = stats_mod.globalStats().snapshot();
        const msg = std.fmt.bufPrint(&buf, "rx_packets={d}\ntx_packets={d}\nrx_bytes={d}\ntx_bytes={d}\nerrors={d}\nsession_lookup_hits={d}\nsession_lookup_misses={d}\nlistener_lookup_hits={d}\nlistener_lookup_misses={d}\nsession_inserts={d}\nsession_evictions={d}\n", .{
            s.rx_packets,          s.tx_packets,            s.rx_bytes,             s.tx_bytes,               s.errors,
            s.session_lookup_hits, s.session_lookup_misses, s.listener_lookup_hits, s.listener_lookup_misses, s.session_inserts,
            s.session_evictions,
        }) catch "";
        writeProcFile(rt, "stats", msg);
        writeStatsBinary(rt, s);
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writer.writeAll("ID,QUEUE,LOAD,RX_PKTS,TX_PKTS\n") catch {
            swallowed.note(.mgmt_io);
        };
        for (rt.shards) |*shard| {
            const rx = if (shard.protocolEngine()) |e| e.stats.rx_frames else 0;
            const tx = if (shard.protocolEngine()) |e| e.stats.tx_frames else 0;
            writer.print("{d},{d},{d},{d},{d}\n", .{
                shard.worker_id, shard.queue_id, shard.load, rx, tx,
            }) catch {
                swallowed.note(.mgmt_io);
            };
        }
        writeProcFile(rt, "workers", fbs.getWritten());
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writer_mod.writeFlowText(&writer);
        writeProcFile(rt, "flow", fbs.getWritten());
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writer_mod.writeQueueText(&writer);
        writeProcFile(rt, "queue", fbs.getWritten());
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writer_mod.writeBatchText(&writer);
        writeProcFile(rt, "batch", fbs.getWritten());
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writer_mod.writeWakeupText(&writer);
        writeProcFile(rt, "wakeup", fbs.getWritten());
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writer_mod.writeDropText(&writer);
        writeProcFile(rt, "drop", fbs.getWritten());
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writer_mod.writeStageText(&writer);
        writeProcFile(rt, "stage", fbs.getWritten());
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writer_mod.writePipelineText(&writer);
        writeProcFile(rt, "pipeline", fbs.getWritten());
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writer_mod.writeTxText(&writer);
        writeProcFile(rt, "tx", fbs.getWritten());
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writer_mod.writeZlinkText(&writer);
        writeProcFile(rt, "zlink", fbs.getWritten());
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writer_mod.writePrometheusText(&writer);
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writer.writeAll("ID,WORKER,PORT,ACTIVE,ZLINK_BOUND,BACKEND_BOUND,XSKMAP_READY,INGRESS_READY,LAST_ERROR\n") catch {
            swallowed.note(.mgmt_io);
        };
        for (rt.shards) |*shard| {
            var l_iter = shard.sessionTable().listener_in_use.iterator(.{});
            while (l_iter.next()) |idx| {
                const l = &shard.sessionTable().listeners[idx];
                writer.print("{d},{d},{d},{any},{any},{any},{any},{any},{any}\n", .{
                    l.id,                                 l.worker,                            l.port,                            l.active,
                    l.runtime_state.zlink_listener_bound, l.runtime_state.backend_queue_bound, l.runtime_state.xskmap_registered, l.runtime_state.ingress_ready,
                    l.runtime_state.last_error,
                }) catch {
                    swallowed.note(.mgmt_io);
                };
            }
        }
        const app_mgr = runtime.app_context.getAppStackManager();
        var live_apps: [16]*runtime.app_context.AppContext = undefined;
        var live_count: usize = 0;
        {
            app_mgr.lock.lock();
            defer app_mgr.lock.unlock();
            var it_apps = app_mgr.apps.valueIterator();
            while (it_apps.next()) |ctx_ptr| {
                if (live_count < live_apps.len) {
                    live_apps[live_count] = ctx_ptr.*;
                    live_count += 1;
                }
            }
        }
        for (live_apps[0..live_count]) |ctx| {
            if (!ctx.retainIngress()) continue;
            defer ctx.releaseIngress();
            for (ctx.stack_runtime.app_shards) |*ashard| {
                ashard.protocol.lockProtocol();
                defer ashard.protocol.unlockProtocol();
                var l_iter = ashard.protocol.context.sessions.listener_in_use.iterator(.{});
                while (l_iter.next()) |idx| {
                    const l = &ashard.protocol.context.sessions.listeners[idx];
                    writer.print("{d},{d},{d},{any},{any},{any},{any},{any},{any}\n", .{
                        l.id,                                 ashard.shard_index,                  l.port,                            l.active,
                        l.runtime_state.zlink_listener_bound, l.runtime_state.backend_queue_bound, l.runtime_state.xskmap_registered, l.runtime_state.ingress_ready,
                        l.runtime_state.last_error,
                    }) catch {
                        swallowed.note(.mgmt_io);
                    };
                }
            }
        }
        writeProcFile(rt, "listeners", fbs.getWritten());
    }

    {
        var response = std.Io.Writer.Allocating.init(std.heap.page_allocator);
        defer response.deinit();
        const writer = &response.writer;
        writeAppRuntimeText(writer, rt);
        writeProcFile(rt, "app-runtime", response.written());
    }

    {
        var response = std.Io.Writer.Allocating.init(std.heap.page_allocator);
        defer response.deinit();
        const writer = &response.writer;
        writeIoPlaneText(writer, rt);
        writeProcFile(rt, "io-plane", response.written());
    }

    {
        var fbs = os_compat.io.FixedBufferStream.init(&buf);
        var writer = fbs.writer();
        writeCapacityText(&writer, rt);
        writeProcFile(rt, "capacity", fbs.getWritten());
    }

    {
        var response = std.Io.Writer.Allocating.init(std.heap.page_allocator);
        defer response.deinit();
        const writer = &response.writer;
        writeContractText(writer, rt);
        writeProcFile(rt, "contract", response.written());
    }
}

/// 契约决策的只读视图：解析后的路径、各版本轴、layout 指纹、Idle/Active。
/// per-app negotiated caps 仍看 `app-runtime`；SDK 侧 partial write 计数不在 daemon。
fn writeContractText(writer: anytype, rt: *runtime.StackRuntime) void {
    var empty: [0]runtime.DebugAppRuntimeInfo = .{};
    const sizing = rt.debugAppRuntimeSnapshot(empty[0..]);
    const state = if (sizing.total_count == 0) "idle" else "active";
    const v = zabi.metadata.version;
    writer.print(
        "schema=zlstack.contract-proc/v1\n" ++
            "abi_version={d}.{d}.{d}\n" ++
            "pool_layout_version={d}\n" ++
            "mgmt_version={d}\n" ++
            "shm_control_version={d}\n" ++
            "layout_hash={d}\n" ++
            "app_ipc_path={s}\n" ++
            "mgmt_path={s}\n" ++
            "proc_path={s}\n" ++
            "state={s}\n" ++
            "app_count={d}\n" ++
            "accept_batch_max={d}\n" ++
            "close_batch_max={d}\n" ++
            "max_record_bytes={d}\n",
        .{
            v.major,
            v.minor,
            v.patch,
            zabi.shm_pool.POOL_LAYOUT_VERSION,
            zabi.mgmt_proto.MGMT_VERSION,
            zabi.shm_control.SHM_ABI_VERSION_1,
            zabi.shm_pool.computeLayoutHash(),
            rt.config.ipc_path,
            rt.config.mgmt_path,
            rt.config.proc_path,
            state,
            sizing.total_count,
            zabi.ipc.ACCEPT_BATCH_MAX,
            zabi.ipc.CLOSE_BATCH_MAX,
            zabi.ipc.MAX_IPC_RECORD_BYTES,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

/// stats.bin 文件格式契约（与 zlstack-cli --verify-shm、zlstat-bin 共用）：
///   StatsFileHeader(16B) + StatsSnapshot(88B)
/// 只接受带头的 versioned 文件；无魔数、版本或尺寸不符一律拒绝。
const STATS_FILE_MAGIC: u32 = zabi.contract.magic.stats_file; // "ZLST"（小端）
const STATS_FILE_VERSION: u16 = zabi.contract.stats_file_version;

pub const StatsFileHeader = extern struct {
    magic: u32,
    version: u16,
    flags: u16,
    snapshot_size: u32,
    reserved: u32,
};

fn writeStatsBinary(rt: *runtime.StackRuntime, snapshot: anytype) void {
    const Snap = @TypeOf(snapshot);
    const snapshot_bytes = std.mem.asBytes(&snapshot);
    const header = StatsFileHeader{
        .magic = STATS_FILE_MAGIC,
        .version = STATS_FILE_VERSION,
        .flags = 0,
        .snapshot_size = @intCast(@sizeOf(Snap)),
        .reserved = 0,
    };
    var buf: [@sizeOf(StatsFileHeader) + @sizeOf(Snap)]u8 = undefined;
    @memcpy(buf[0..@sizeOf(StatsFileHeader)], std.mem.asBytes(&header));
    @memcpy(buf[@sizeOf(StatsFileHeader)..], snapshot_bytes);
    writeProcFile(rt, "stats.bin", &buf);
}

fn writeProcFile(rt: *runtime.StackRuntime, name: []const u8, content: []const u8) void {
    if (rt.config.proc_path.len == 0) return;
    var path_buf: [512]u8 = undefined;
    const path = std.fmt.bufPrint(&path_buf, "{s}/{s}", .{ rt.config.proc_path, name }) catch return;
    const fd = os_compat.fs.openFileAbsolute(path, .{ .write = true, .create = true, .truncate = true, .nofollow = true, .nonblock = true }) catch -1;
    if (fd >= 0) {
        defer os_compat.fs.close(fd);
        writeAllReliable(fd, content) catch {
            swallowed.note(.mgmt_io);
        };
    }
}

fn writeAllReliable(fd: i32, data: []const u8) !void {
    var offset: usize = 0;
    while (offset < data.len) {
        const rc = std.os.linux.write(fd, data.ptr + offset, data.len - offset);
        const err = std.os.linux.errno(rc);
        if (err == .INTR) continue;
        if (err != .SUCCESS or rc == 0) return error.WriteError;
        offset += @intCast(rc);
    }
}

fn writeCapacityText(writer: anytype, rt: *runtime.StackRuntime) void {
    _ = rt;
    const snap = capacity_model.loadLatestSnapshot();
    capacity_model.renderLine(writer, &snap);
    writer.writeAll("\n") catch {
        swallowed.note(.mgmt_io);
    };
}

test "countOpenFds: 至少含 stdio 且新增 fd 可被观测" {
    const before = countOpenFds();
    // stdin/stdout/stderr 常驻，计数至少为 3（/proc/self/fd 自身扫描时也多开一个临时 fd，仍不影响下界）。
    try std.testing.expect(before >= 3);

    const fd_rc = std.os.linux.open(os_paths.dev_null, .{ .ACCMODE = .RDONLY }, 0);
    try std.testing.expectEqual(std.os.linux.errno(fd_rc), .SUCCESS);
    const extra: i32 = @intCast(fd_rc);
    defer _ = std.os.linux.close(extra);

    // 持有一个额外 fd 时，计数应严格大于 before。
    const during = countOpenFds();
    try std.testing.expect(during > before);
}

test "mgmt_server: stop without a management thread preserves an existing socket path" {
    if (mgmt_thread != null or runtime.getOrNull() != null) return error.SkipZigTest;
    var buf: [128]u8 = undefined;
    const path = try std.fmt.bufPrintZ(&buf, "/tmp/zlstack-mgmt-stop-{d}", .{std.os.linux.getpid()});
    const created = std.os.linux.open(path.ptr, .{ .ACCMODE = .WRONLY, .CREAT = true, .EXCL = true }, 0o600);
    try std.testing.expectEqual(std.os.linux.E.SUCCESS, std.os.linux.errno(created));
    _ = std.os.linux.close(@intCast(created));
    defer _ = std.os.linux.unlink(path.ptr);
    const old_path = config_access.get().mgmt_path;
    config_access.getMut().mgmt_path = path;
    defer config_access.getMut().mgmt_path = old_path;
    stop();
    const reopened = std.os.linux.open(path.ptr, .{ .ACCMODE = .RDONLY }, 0);
    try std.testing.expectEqual(std.os.linux.E.SUCCESS, std.os.linux.errno(reopened));
    _ = std.os.linux.close(@intCast(reopened));
}

test "writeFdWatermark: 输出契约键与分级" {
    var alloc_w = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer alloc_w.deinit();
    writeFdWatermark(&alloc_w.writer);
    const out = alloc_w.written();
    try std.testing.expect(std.mem.indexOf(u8, out, "fd_open=") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "fd_soft_limit=") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "fd_hard_limit=") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "fd_watermark_level=") != null);
    // 分级只能是 ok/warn/critical 之一。
    const has_ok = std.mem.indexOf(u8, out, "fd_watermark_level=ok") != null;
    const has_warn = std.mem.indexOf(u8, out, "fd_watermark_level=warn") != null;
    const has_crit = std.mem.indexOf(u8, out, "fd_watermark_level=critical") != null;
    try std.testing.expect(has_ok or has_warn or has_crit);
}

test "mgmt_server: app-resource-json snapshots PID under app-list then connection lock" {
    const shm_pool = @import("zlstack_abi").shm_pool;
    var header: shm_pool.ShmPoolHeader = undefined;
    header.shard_count = 4;
    header.sub_ring_capacity = 8;
    header.tx_write_index = .init(12);
    header.tx_read_index = .init(10);
    var subrings = std.mem.zeroes([4]shm_pool.ShmSubRing);
    for (&subrings, 0..) |*ring, idx| {
        ring.write_index = .init(if (idx == 0) 5 else if (idx == 1) 9 else 0);
        ring.read_index = .init(if (idx == 0) 2 else if (idx == 1) 4 else 0);
        ring.drain_lock = .init(false);
        ring.push_lock = .init(false);
    }

    var pool: shm_pool.ShmPool = undefined;
    pool.header = &header;
    pool.rx_sub_rings = &subrings;
    pool.udp_rx_sub_rings = &subrings;
    pool.sub_ring_capacity = header.sub_ring_capacity;
    pool.sub_ring_mask = header.sub_ring_capacity - 1;
    var app: uds_app.App = undefined;
    app.app_id = 7;
    app.pid = 43210;
    app.drain_shard = 0;
    app.conns_lock = .{};
    app.conns = std.ArrayList(u64).empty;
    defer app.conns.deinit(std.testing.allocator);
    try app.conns.append(std.testing.allocator, 101);
    try app.conns.append(std.testing.allocator, 102);
    app.shm_pool = pool;
    app.has_shm_pool = true;

    var apps = std.ArrayList(*uds_app.App).empty;
    defer apps.deinit(std.testing.allocator);
    try apps.append(std.testing.allocator, &app);
    var apps_lock: uds_app.Mutex = .{};

    const snapshot = snapshotAppResourceByPid(&apps, &apps_lock, 43210).?;
    try std.testing.expectEqual(@as(u32, 7), snapshot.app_id);
    try std.testing.expectEqual(@as(i32, 43210), snapshot.app_pid);
    try std.testing.expectEqual(@as(usize, 2), snapshot.connections);
    try std.testing.expectEqual(@as(u32, 0), snapshot.rx_subrings[0].shard_id);
    try std.testing.expectEqual(@as(u32, 8), snapshot.rx_subrings[0].capacity);
    try std.testing.expectEqual(@as(u64, 5), snapshot.rx_subrings[0].write_index);
    try std.testing.expectEqual(@as(u64, 2), snapshot.rx_subrings[0].read_index);
    try std.testing.expectEqual(@as(u32, 1), snapshot.rx_subrings[1].shard_id);
    try std.testing.expectEqual(@as(u64, 9), snapshot.rx_subrings[1].write_index);
    try std.testing.expectEqual(@as(u64, 4), snapshot.rx_subrings[1].read_index);
    try std.testing.expect(snapshotAppResourceByPid(&apps, &apps_lock, 43211) == null);

    var rendered = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer rendered.deinit();
    writeAppResourceSnapshot(&rendered.writer, 43210, snapshot);
    try std.testing.expectEqualStrings(
        "{\"app_present\":true,\"app_pid\":43210,\"app_id\":7,\"connections\":2,\"drain_shard\":0,\"tx_scheduled\":false,\"tx_work_pending\":false,\"tx_write_index\":12,\"tx_read_index\":10,\"rx_subrings_consistency\":\"independent_atomic_reads\",\"rx_subrings_interpretation\":\"ring_push_pop_including_cleanup_not_app_processing_or_buffer_lease\",\"rx_subrings\":[{\"shard_id\":0,\"capacity\":8,\"write_index\":5,\"read_index\":2},{\"shard_id\":1,\"capacity\":8,\"write_index\":9,\"read_index\":4},{\"shard_id\":2,\"capacity\":8,\"write_index\":0,\"read_index\":0},{\"shard_id\":3,\"capacity\":8,\"write_index\":0,\"read_index\":0}]}\n",
        rendered.written(),
    );
    rendered.clearRetainingCapacity();
    writeAppResourceSnapshot(&rendered.writer, 43211, null);
    try std.testing.expectEqualStrings("{\"app_present\":false,\"app_pid\":43211}\n", rendered.written());
}

test "mgmt_server: sysctl distinguishes runtime tuning from restart-required keys" {
    const log_mod = @import("../common/log.zig");
    const saved_level = log_mod.getLevel();
    const saved_msl = config_mod.rtTcpMslMs();
    const saved_conn = config_mod.rtMaxTcpConn();
    const saved_sample_ms = config_mod.rtStatsSampleIntervalMs();
    const saved_flow_ctrl = config_mod.rtFlowCtrlEnabled();
    defer {
        log_mod.setLevel(saved_level);
        config_mod.rtSetTcpMslMs(saved_msl);
        config_access.getMut().rt_max_tcp_conn.store(saved_conn, .release);
        _ = config_mod.rtSetStatsSampleIntervalMs(saved_sample_ms);
        config_mod.rtSetFlowCtrlEnabled(saved_flow_ctrl);
    }

    var out = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer out.deinit();

    var it_list = std.mem.tokenizeAny(u8, "list", " ");
    routeSysctl(&out.writer, &it_list);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "zlink.tcp_msl_ms = ") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "[runtime]") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "mem.umem_size_mb = ") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "[restart_required]") != null);

    out.clearRetainingCapacity();
    var it_set_msl = std.mem.tokenizeAny(u8, "set zlink.tcp_msl_ms=250", " ");
    routeSysctl(&out.writer, &it_set_msl);
    try std.testing.expectEqualStrings("ok: zlink.tcp_msl_ms = 250 (runtime)\n", out.written());
    try std.testing.expectEqual(@as(u32, 250), config_mod.rtTcpMslMs());

    out.clearRetainingCapacity();
    var it_set_conn = std.mem.tokenizeAny(u8, "set zlink.max_tcp_conn=4096", " ");
    routeSysctl(&out.writer, &it_set_conn);
    try std.testing.expectEqualStrings("ok: zlink.max_tcp_conn = 4096 (runtime)\n", out.written());
    try std.testing.expectEqual(@as(u32, 4096), config_mod.rtMaxTcpConn());

    out.clearRetainingCapacity();
    var it_grow_conn = std.mem.tokenizeAny(u8, "set zlink.max_tcp_conn=999999", " ");
    routeSysctl(&out.writer, &it_grow_conn);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "enlarging requires daemon restart") != null);

    out.clearRetainingCapacity();
    var it_static = std.mem.tokenizeAny(u8, "set mem.umem_size_mb=512", " ");
    routeSysctl(&out.writer, &it_static);
    try std.testing.expectEqualStrings("error: 'mem.umem_size_mb' requires daemon restart (restart_required)\n", out.written());

    out.clearRetainingCapacity();
    var it_sample = std.mem.tokenizeAny(u8, "set stats.sample_interval_ms=250", " ");
    routeSysctl(&out.writer, &it_sample);
    try std.testing.expectEqualStrings("ok: stats.sample_interval_ms = 250 (runtime)\n", out.written());
    try std.testing.expectEqual(@as(u32, 250), config_mod.rtStatsSampleIntervalMs());

    out.clearRetainingCapacity();
    var it_bad_sample = std.mem.tokenizeAny(u8, "set stats.sample_interval_ms=1", " ");
    routeSysctl(&out.writer, &it_bad_sample);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "out of range") != null);

    out.clearRetainingCapacity();
    var it_fc = std.mem.tokenizeAny(u8, "set zlink.flow_ctrl_enabled=false", " ");
    routeSysctl(&out.writer, &it_fc);
    try std.testing.expectEqualStrings("ok: zlink.flow_ctrl_enabled = false (runtime)\n", out.written());
    try std.testing.expectEqual(false, config_mod.rtFlowCtrlEnabled());
}
