// ============================================================================
//! 调度器模块
//! 工作线程亲和调度器
//
//! 功能说明：
//! - 根据 Flow ID 和亲和性模式为连接分配 Worker
//! - 委托给 worker.chooseWorkerWithAffinity 实现具体调度策略
// ============================================================================
const worker_mod = @import("../runtime/worker/worker.zig");
const types = @import("../common/types.zig");
const config = @import("../config.zig");

// 根据流标识符和亲和性模式为连接分配目标 Worker
pub fn assign(flow: types.FlowId, workers: []worker_mod.WorkerShard, affinity: config.AffinityMode) types.WorkerId {
    return worker_mod.chooseWorkerWithAffinity(flow, workers, affinity);
}
