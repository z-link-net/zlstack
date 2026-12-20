//! Prometheus 文本导出（mgmt_writer_prometheus）
//! 从 mgmt_writer.zig 拆分：/metrics 指标文本。
const af_xdp = @import("../backend/af_xdp/main.zig");
const bootstrap = @import("../runtime/core/bootstrap.zig");
const stats_mod = @import("stats.zig");
const lock_metrics = @import("../runtime/core/protocol_lock_metrics.zig");
const swallowed = @import("../common/swallowed.zig");
const mgmt_writer_mod = @import("mgmt_writer.zig");
const state_obs = @import("../ipc/uds/state_observability.zig");

fn writePrometheusGauge(writer: anytype, name: []const u8, value: u64) void {
    writer.print("{s} {d}\n", .{ name, value }) catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writePrometheusText(writer: anytype) void {
    // 归因入口标注（立项 20261106 特性二）：`/metrics` Prometheus 文本导出计入 metrics 角色。
    const prev_caller = lock_metrics.enterCaller(.metrics);
    defer lock_metrics.exitCaller(prev_caller);
    const s = stats_mod.globalStats().snapshot();
    const q = af_xdp.debugQueueTelemetry(bootstrap.config().af_xdp_queue);
    const drop_diag = mgmt_writer_mod.runtimeDropDiag();
    const drop_total = af_xdp.debugDropCount() + af_xdp.debugRxDropped() + af_xdp.debugTxInvalid() + s.errors;
    const b = stats_mod.globalBatchStats().snapshot();
    const b_avg: u64 = if (b.rx_samples > 0) b.rx_total / b.rx_samples else 0;
    const b_p95: u64 = mgmt_writer_mod.estimateRxBatchP95(b);

    writer.writeAll("# TYPE zlstack_flow_ingress_packets gauge\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_flow_ingress_packets", s.rx_packets);
    writer.writeAll("# TYPE zlstack_flow_processing_packets gauge\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_flow_processing_packets", s.stage.app_handler_calls);
    writer.writeAll("# TYPE zlstack_flow_egress_packets gauge\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_flow_egress_packets", s.tx_packets);

    writer.writeAll("# TYPE zlstack_queue_rx_ring_occupancy gauge\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_queue_rx_ring_occupancy", q.rx_ring_occupancy);
    writePrometheusGauge(writer, "zlstack_queue_tx_ring_occupancy", q.tx_ring_occupancy);
    writePrometheusGauge(writer, "zlstack_queue_fill_ring_occupancy", q.fill_ring_occupancy);
    writePrometheusGauge(writer, "zlstack_queue_completion_ring_occupancy", q.completion_ring_occupancy);
    writePrometheusGauge(writer, "zlstack_queue_mirror_ring_occupancy", q.mirror_ring_occupancy);
    writePrometheusGauge(writer, "zlstack_queue_free_ring_occupancy", q.free_ring_occupancy);

    // ── TAP 报文镜像观测 ──
    {
        const tap_mirror = @import("tap_mirror.zig");
        const tm_st = tap_mirror.global_tap_mirror.getStatus();
        writer.writeAll("# TYPE zlstack_mirror_enabled gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_mirror_enabled", if (tm_st.enabled) 1 else 0);
        writer.writeAll("# TYPE zlstack_mirror_packets_total counter\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_mirror_packets_total", tm_st.mirrored_packets);
        writer.writeAll("# TYPE zlstack_mirror_dropped_total counter\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_mirror_dropped_total", tm_st.dropped_packets);
        writer.writeAll("# TYPE zlstack_mirror_queue_occupancy gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_mirror_queue_occupancy", tm_st.queue_occupancy);
    }

    writer.writeAll("# TYPE zlstack_drop_total gauge\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_drop_total", drop_total);
    writePrometheusGauge(writer, "zlstack_drop_rx_drop", af_xdp.debugRxDropped());
    writePrometheusGauge(writer, "zlstack_drop_tx_drop", af_xdp.debugTxInvalid() + af_xdp.debugDropCount());
    writePrometheusGauge(writer, "zlstack_drop_event_queue_depth", drop_diag.event_queue_depth);
    writePrometheusGauge(writer, "zlstack_drop_event_queue_drop", drop_diag.event_queue_drop);
    writePrometheusGauge(writer, "zlstack_drop_rx_queue_drop", drop_diag.rx_queue_drop);

    writer.writeAll("# TYPE zlstack_batch_avg gauge\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_batch_avg", b_avg);
    writePrometheusGauge(writer, "zlstack_batch_p95", b_p95);
    writePrometheusGauge(writer, "zlstack_batch_max", b.rx_max);
    writePrometheusGauge(writer, "zlstack_batch_samples", b.rx_samples);

    writer.writeAll("# TYPE zlstack_tx_packets gauge\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_tx_packets", s.tx_packets);
    writePrometheusGauge(writer, "zlstack_tx_bytes", s.tx_bytes);

    // ── 会话与监听器查找命中率观测 ──
    writer.writeAll("# TYPE zlstack_session_lookup_hits counter\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_session_lookup_hits", s.session_lookup_hits);
    writer.writeAll("# TYPE zlstack_session_lookup_misses counter\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_session_lookup_misses", s.session_lookup_misses);
    writer.writeAll("# TYPE zlstack_listener_lookup_hits counter\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_listener_lookup_hits", s.listener_lookup_hits);
    writer.writeAll("# TYPE zlstack_listener_lookup_misses counter\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_listener_lookup_misses", s.listener_lookup_misses);
    writer.writeAll("# TYPE zlstack_session_inserts counter\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_session_inserts", s.session_inserts);
    writer.writeAll("# TYPE zlstack_session_evictions counter\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_session_evictions", s.session_evictions);

    const sess_total = s.session_lookup_hits + s.session_lookup_misses;
    const sess_hit_ratio_pct: u64 = if (sess_total > 0) (s.session_lookup_hits * 100) / sess_total else 0;
    writer.writeAll("# TYPE zlstack_session_lookup_hit_ratio gauge\n") catch {
        swallowed.note(.mgmt_io);
    };
    writePrometheusGauge(writer, "zlstack_session_lookup_hit_ratio", sess_hit_ratio_pct);

    // ── SHM delivery queue / flush batch 观测 ──
    {
        const dq_sum = state_obs.counters.delivery_queue_depth_sum.load(.monotonic);
        const dq_samples = state_obs.counters.delivery_queue_depth_samples.load(.monotonic);
        const dq_max = state_obs.counters.delivery_queue_depth_max.load(.monotonic);
        const dq_avg: u64 = if (dq_samples > 0) dq_sum / dq_samples else 0;
        const fi = state_obs.counters.tx_flush_items.load(.monotonic);
        const fd = state_obs.counters.tx_flush_dispatched.load(.monotonic);
        const flush_avg_batch: u64 = if (fd > 0) fi / fd else 0;
        writer.writeAll("# TYPE zlstack_delivery_queue_depth_avg gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_delivery_queue_depth_avg", dq_avg);
        writer.writeAll("# TYPE zlstack_delivery_queue_depth_max gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_delivery_queue_depth_max", dq_max);
        writer.writeAll("# TYPE zlstack_delivery_queue_depth_samples gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_delivery_queue_depth_samples", dq_samples);
        writer.writeAll("# TYPE zlstack_flush_avg_batch gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_flush_avg_batch", flush_avg_batch);
        writer.writeAll("# TYPE zlstack_flush_items gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_flush_items", fi);
    }

    // ── 活跃连接与监听器观测 ──
    {
        const runtime_mod = @import("../runtime/core/init.zig");
        var conn_count: u64 = 0;
        var listener_count: u64 = 0;
        if (runtime_mod.getOrNull()) |rt| {
            for (rt.shards) |*shard| {
                conn_count += shard.sessionTable().countConns();
                listener_count += shard.sessionTable().countListeners();
            }
            const app_mgr = runtime_mod.app_context.getAppStackManager();
            var live_apps: [16]*runtime_mod.app_context.AppContext = undefined;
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
                    conn_count += ashard.protocol.context.sessions.countConns();
                    listener_count += ashard.protocol.context.sessions.countListeners();
                }
            }
        }
        writer.writeAll("# TYPE zlstack_active_connections gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_active_connections", conn_count);
        writer.writeAll("# TYPE zlstack_active_listeners gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_active_listeners", listener_count);
    }

    // ── SHM 借出水位 (Lend Pool Watermark) 观测 ──
    {
        var total_lend: u64 = 0;
        var free_lend: u64 = 0;
        var q_idx: u32 = 0;
        var sampled_queues: u32 = 0;
        while (q_idx < af_xdp.MAX_QUEUES) : (q_idx += 1) {
            if (af_xdp.getLendArbiter(q_idx)) |arb| {
                const snapshot = arb.snapshot();
                total_lend += snapshot.lend_count;
                free_lend += snapshot.free;
                sampled_queues += 1;
            }
        }
        var source_is_queue = true;
        if (sampled_queues == 0 and total_lend == 0) {
            total_lend = bootstrap.config().af_xdp_lend_chunks;
            free_lend = total_lend;
            source_is_queue = false;
        }
        const used_lend = total_lend -| free_lend;
        const watermark_ratio: u64 = if (total_lend > 0) (used_lend * 100) / total_lend else 0;

        writer.writeAll("# TYPE zlstack_shm_lend_chunks_total gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_shm_lend_chunks_total", total_lend);
        writer.writeAll("# TYPE zlstack_shm_lend_chunks_free gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_shm_lend_chunks_free", free_lend);
        writer.writeAll("# TYPE zlstack_shm_lend_chunks_used gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_shm_lend_chunks_used", used_lend);
        writer.writeAll("# TYPE zlstack_shm_lend_watermark_ratio gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_shm_lend_watermark_ratio", watermark_ratio);
        writer.writeAll("# TYPE zlstack_shm_lend_source_queue gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_shm_lend_source_queue", if (source_is_queue) 1 else 0);
        writer.writeAll("# TYPE zlstack_shm_lend_sampled_queues gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_shm_lend_sampled_queues", sampled_queues);
    }

    // ── 流水线阶段与容量模型观测 (Latency & Capacity Model) ──
    {
        const cap_mod = @import("capacity_model.zig");
        const snap = cap_mod.loadLatestSnapshot();
        writer.writeAll("# TYPE zlstack_system_capacity_rps gauge\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_system_capacity_rps", snap.system_capacity_rps);

        for (snap.stages, 0..) |st, i| {
            const st_name = cap_mod.stage_names[i];
            writer.print(
                "zlstack_stage_arrival_rate{{stage=\"{s}\"}} {d:.2}\n" ++
                    "zlstack_stage_processed_rate{{stage=\"{s}\"}} {d:.2}\n" ++
                    "zlstack_stage_queue_wait_us{{stage=\"{s}\"}} {d}\n" ++
                    "zlstack_stage_queue_depth_p50{{stage=\"{s}\"}} {d}\n" ++
                    "zlstack_stage_queue_depth_p90{{stage=\"{s}\"}} {d}\n" ++
                    "zlstack_stage_queue_depth_max{{stage=\"{s}\"}} {d}\n",
                .{ st_name, st.arrival_rate, st_name, st.processed_rate, st_name, st.queue_wait_us, st_name, st.depth_p50, st_name, st.depth_p90, st_name, st.depth_max },
            ) catch {
                swallowed.note(.mgmt_io);
            };
        }

        const pipe = @import("pipeline_counters.zig");
        const p = pipe.snapshot();
        writer.writeAll("# TYPE zlstack_pipeline_conn_established counter\n") catch {
            swallowed.note(.mgmt_io);
        };
        writePrometheusGauge(writer, "zlstack_pipeline_conn_established", p.conn_established);
    }

    // P1-4: 延迟直方图 Prometheus 导出
    // 从 trace.zig 的 LatencyHistogram 聚合所有线程的数据，
    // 输出 per-stage count/avg/p50/p90/p99/p999 指标
    // 优化：当 SHM 未初始化时跳过聚合（避免无意义的大结构体拷贝）
    {
        const trace_mod = @import("trace.zig");
        if (trace_mod.g_shm == null) {
            writer.writeAll("# TYPE zlstack_latency_count counter\n") catch {
                swallowed.note(.mgmt_io);
            };
            writer.writeAll("zlstack_latency_count 0\n") catch {
                swallowed.note(.mgmt_io);
            };
        } else {
            const aggregated = trace_mod.aggregateAllThreadLatenciesPublic();
            writer.writeAll("# TYPE zlstack_latency_count counter\n") catch {
                swallowed.note(.mgmt_io);
            };
            writer.writeAll("# TYPE zlstack_latency_avg_us gauge\n") catch {
                swallowed.note(.mgmt_io);
            };
            writer.writeAll("# TYPE zlstack_latency_p50_us gauge\n") catch {
                swallowed.note(.mgmt_io);
            };
            writer.writeAll("# TYPE zlstack_latency_p90_us gauge\n") catch {
                swallowed.note(.mgmt_io);
            };
            writer.writeAll("# TYPE zlstack_latency_p99_us gauge\n") catch {
                swallowed.note(.mgmt_io);
            };
            writer.writeAll("# TYPE zlstack_latency_p999_us gauge\n") catch {
                swallowed.note(.mgmt_io);
            };
            writer.writeAll("# TYPE zlstack_latency_max_us gauge\n") catch {
                swallowed.note(.mgmt_io);
            };
            for (aggregated, 0..) |h, i| {
                if (h.count == 0) continue;
                const stage_name = trace_mod.stageNamesPublic()[i];
                writer.print(
                    "zlstack_latency_count{{stage=\"{s}\"}} {d}\n" ++
                        "zlstack_latency_avg_us{{stage=\"{s}\"}} {d:.1}\n" ++
                        "zlstack_latency_p50_us{{stage=\"{s}\"}} {d:.1}\n" ++
                        "zlstack_latency_p90_us{{stage=\"{s}\"}} {d:.1}\n" ++
                        "zlstack_latency_p99_us{{stage=\"{s}\"}} {d:.1}\n" ++
                        "zlstack_latency_p999_us{{stage=\"{s}\"}} {d:.1}\n" ++
                        "zlstack_latency_max_us{{stage=\"{s}\"}} {d:.1}\n",
                    .{
                        stage_name, h.count,
                        stage_name, @as(f64, @floatFromInt(h.avgNs())) / 1000.0,
                        stage_name, @as(f64, @floatFromInt(h.percentile(0.50))) / 1000.0,
                        stage_name, @as(f64, @floatFromInt(h.percentile(0.90))) / 1000.0,
                        stage_name, @as(f64, @floatFromInt(h.percentile(0.99))) / 1000.0,
                        stage_name, @as(f64, @floatFromInt(h.percentile(0.999))) / 1000.0,
                        stage_name, @as(f64, @floatFromInt(h.maxBucketNs())) / 1000.0,
                    },
                ) catch {
                    swallowed.note(.mgmt_io);
                };
            }
        }
    }
}
