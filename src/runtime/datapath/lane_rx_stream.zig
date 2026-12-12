//! AppRuntimeWorker RX 流（lane_rx_stream）。
//
// 2026-09-09: 从巨石源文件 app_runtime_worker.zig 拆出的 RX 流
// 关注点。物理 RX ingest（recvBackendRxBatch/ingestBackendRx）与 Router 准入
// 在 rx_ingress.zig；本模块承载 lane 侧 RX 流的顶层入口（跨 Runtime 采纳的
// PacketBuf 直接进入协议引擎），并重导出 rx_ingress 的 RX 流入口，使
// app_runtime_worker 的 RX 委托统一经本模块路由。
const std = @import("std");
const zlink = @import("zlink");
const worker_mod = @import("../app/app_runtime_worker.zig");
const AppRuntimeWorker = worker_mod.AppRuntimeWorker;
const rx_ingress = @import("rx_ingress.zig");

/// 采纳来自其他 Runtime 的 PacketBuf，直接进入本 shard 协议引擎。
/// 物理 QueueOwner 仍拥有 buffer，本 shard 拥有协议执行与逻辑 lease。
pub fn ingestRuntimeRxPacket(self: *AppRuntimeWorker, packet: *zlink.buffer.PacketBuf, now_ns: u64) !void {
    try self.enterExecutionLoop();
    defer self.runtime_context.leaveExecution(self.worker_id) catch |err| {
        std.log.err("AppRuntimeWorker runtime RX execution owner release failed queue={} worker={} err={}", .{ self.queue_id, self.worker_id, err });
    };
    const engine = self.protocolEngine() orelse return error.RuntimeNotReady;
    engine.ingestBatch(&[_]*zlink.buffer.PacketBuf{packet}, now_ns);
    self.shard_batch_stats.recordRx(1);
}

// ============================================================================
// RX 流委托（物理 RX ingest / Router 准入）
// ============================================================================
// 保持单一事实来源在 rx_ingress.zig；此处命名化 lane_rx_stream 路由。

pub const recvBackendRxBatch = rx_ingress.recvBackendRxBatch;
pub const makeRxBatch = rx_ingress.makeRxBatch;
pub const admitRxDescriptors = rx_ingress.admitRxDescriptors;
pub const activeIngressRouter = rx_ingress.activeIngressRouter;
pub const expireIngressFlows = rx_ingress.expireIngressFlows;
pub const ingestPacketBatch = rx_ingress.ingestPacketBatch;
pub const ingestBackendRx = rx_ingress.ingestBackendRx;
pub const ingestBackendRxIntoScratch = rx_ingress.ingestBackendRxIntoScratch;
pub const fastPathArpPackets = rx_ingress.fastPathArpPackets;
pub const mapAdmissionReason = rx_ingress.mapAdmissionReason;
pub const mapHandoffReason = rx_ingress.mapHandoffReason;
pub const mapRouterReason = rx_ingress.mapRouterReason;
pub const releaseRejectedRxItem = rx_ingress.releaseRejectedRxItem;
pub const rollbackPublishedIngressFlow = rx_ingress.rollbackPublishedIngressFlow;
pub const popAdmittedRxDescriptor = rx_ingress.popAdmittedRxDescriptor;
pub const consumeAdmittedRxDescriptor = rx_ingress.consumeAdmittedRxDescriptor;
pub const freeRejectedPacket = rx_ingress.freeRejectedPacket;
pub const claimProtocolOwner = rx_ingress.claimProtocolOwner;
pub const recordIngressPath = rx_ingress.recordIngressPath;
pub const accountTerminal = rx_ingress.accountTerminal;
pub const recordQueueOwnerTerminal = rx_ingress.recordQueueOwnerTerminal;
pub const submitTypedRxItem = rx_ingress.submitTypedRxItem;
pub const TypedSubmitResult = rx_ingress.TypedSubmitResult;
pub const DEFAULT_INGRESS_FLOW_IDLE_NS = rx_ingress.DEFAULT_INGRESS_FLOW_IDLE_NS;
pub const DEFAULT_INGRESS_FLOW_EXPIRE_BUDGET = rx_ingress.DEFAULT_INGRESS_FLOW_EXPIRE_BUDGET;

// ingress_parser 重导出（payload/端口/流键提取），供调用方经 lane 命名访问。
pub const ingress_parser = @import("ingress_parser.zig");
pub const packetData = ingress_parser.packetData;
pub const extractDestPort = ingress_parser.extractDestPort;
pub const extractFlowKey = ingress_parser.extractFlowKey;
pub const extractIngressFlowKey = ingress_parser.extractIngressFlowKey;
pub const isInitialTcpSyn = ingress_parser.isInitialTcpSyn;
