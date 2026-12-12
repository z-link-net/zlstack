//! AF_XDP 后端模块入口。
//! 将 af_xdp 子模块中的所有函数重新导出，提供统一的 AF_XDP 后端口。

pub const af_xdp = @import("af_xdp/main.zig");

pub const init = af_xdp.init;
pub const deinit = af_xdp.deinit;
pub const send = af_xdp.send;
pub const recv = af_xdp.recv;
pub const sendBatch = af_xdp.sendBatch;
pub const recvBatch = af_xdp.recvBatch;
pub const recvBatchPkt = af_xdp.recvBatchPkt;
pub const sendBatchPkt = af_xdp.sendBatchPkt;
pub const poll = af_xdp.poll;
pub const stats = af_xdp.stats;
pub const capabilities = af_xdp.capabilities;
pub const ops = af_xdp.ops;

// B5 NUMA 观测：拓扑记录（NIC node/probe 降级/绑定节点/UMEM 实际页位置）。
pub const numaTopology = af_xdp.numaTopology;
pub const NumaTopology = af_xdp.NumaTopology;

pub fn getLoopback() *@TypeOf(af_xdp.loopback) {
    return &af_xdp.loopback;
}
pub const MAX_QUEUES = af_xdp.MAX_QUEUES;
pub const MirrorDesc = af_xdp.MirrorDesc;
pub const MirrorRing = af_xdp.MirrorRing;
pub const FreeRing = af_xdp.FreeRing;
pub const RealCtx = af_xdp.RealCtx;

pub fn getCurrentCtx() ?*RealCtx {
    return af_xdp.current_ctx;
}

pub const setCurrentQueue = af_xdp.setCurrentQueue;
pub const setCurrentBackendQueue = af_xdp.setCurrentBackendQueue;
pub const registerExplicitPort = af_xdp.registerExplicitPort;
pub const registerUdpPort = af_xdp.registerUdpPort;
pub const unregisterExplicitPort = af_xdp.unregisterExplicitPort;
pub const unregisterUdpPort = af_xdp.unregisterUdpPort;
pub const getUmemFd = af_xdp.getUmemFd;
pub const getXskFd = af_xdp.getXskFd;
pub const getMirrorRing = af_xdp.getMirrorRing;
pub const getUmemMapPtr = af_xdp.getUmemMapPtr;
pub const flushFreeRing = af_xdp.flushFreeRing;
pub const packetSlice = af_xdp.packetSlice;
pub const isProtectedFd = af_xdp.isProtectedFd;

pub const debugStageName = af_xdp.debugStageName;
pub const debugWakeupCount = af_xdp.debugWakeupCount;
pub const debugRxSeenPackets = af_xdp.debugRxSeenPackets;
pub const debugHasOpenXsk = af_xdp.debugHasOpenXsk;
pub const debugQueue = af_xdp.debugQueue;
pub const debugUmemBytes = af_xdp.debugUmemBytes;
pub const debugUmemAllocated = af_xdp.debugUmemAllocated;
pub const debugRxRingReady = af_xdp.debugRxRingReady;
pub const debugTxRingReady = af_xdp.debugTxRingReady;
pub const debugRxEntries = af_xdp.debugRxEntries;
pub const debugTxEntries = af_xdp.debugTxEntries;
pub const debugPollFdCalls = af_xdp.debugPollFdCalls;
pub const debugPollFdLastErrno = af_xdp.debugPollFdLastErrno;
pub const debugNeedWakeup = af_xdp.debugNeedWakeup;
pub const debugFillLevel = af_xdp.debugFillLevel;
pub const debugCompLevel = af_xdp.debugCompLevel;
pub const debugQueueTelemetry = af_xdp.debugQueueTelemetry;
pub const debugRxDropped = af_xdp.debugRxDropped;
pub const debugTxInvalid = af_xdp.debugTxInvalid;
pub const ensureLazyInitForEpoll = af_xdp.ensureLazyInitForEpoll;
pub const debugIfindex = af_xdp.debugIfindex;
pub const debugBindAttempted = af_xdp.debugBindAttempted;
pub const debugBindOk = af_xdp.debugBindOk;
pub const debugMapRegistered = af_xdp.debugMapRegistered;
pub const ensureMapRegistered = af_xdp.ensureMapRegistered;
pub const debugBindLastErrno = af_xdp.debugBindLastErrno;
pub const debugBindLastFlags = af_xdp.debugBindLastFlags;
pub const debugBindCalls = af_xdp.debugBindCalls;
pub const debugXskFd = af_xdp.debugXskFd;
pub const debugBackendSnapshot = af_xdp.debugBackendSnapshot;
pub const AfXdpQueueSnapshot = af_xdp.AfXdpQueueSnapshot;
pub const queueSnapshot = af_xdp.queueSnapshot;
pub const getGlobalRxDrops = af_xdp.getGlobalRxDrops;
pub const debugPollCalls = af_xdp.debugPollCalls;
pub const isDataPlaneReady = af_xdp.isDataPlaneReady;
pub const waitForDataPlaneReady = af_xdp.waitForDataPlaneReady;
pub fn setXskMapReadyCallback(cb: ?*const fn (u32) void) void {
    af_xdp.on_xsk_map_ready_callback = cb;
}
