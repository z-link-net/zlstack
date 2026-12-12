//! worker 调度与分片类型的统一对外导出入口。
const sched = @import("worker_sched.zig");
const shard = @import("../app/app_runtime_worker.zig");

pub const MAX_QUEUES = sched.MAX_QUEUES;
pub const handoff_execution_mode = sched.handoff_execution_mode;
pub const WorkerShard = sched.WorkerShard;
pub const shouldMaterializeAcceptedConn = sched.shouldMaterializeAcceptedConn;
pub const AppRuntimeWorker = shard.AppRuntimeWorker;
pub const PWorkerStage = shard.PWorkerStage;
pub const PW_LAT_STAGES = shard.PW_LAT_STAGES;
pub const ShmFwdStage = shard.ShmFwdStage;
pub const SHM_FWD_STAGES = shard.SHM_FWD_STAGES;
pub const bindWorkerToQueue = sched.bindWorkerToQueue;
pub const workerForQueue = sched.workerForQueue;
pub const queueForWorker = sched.queueForWorker;
pub const chooseWorker = sched.chooseWorker;
pub const chooseWorkerByQueue = sched.chooseWorkerByQueue;
pub const chooseWorkerWithAffinity = sched.chooseWorkerWithAffinity;
pub const incLoad = sched.incLoad;
pub const decLoad = sched.decLoad;
pub const handoff = sched.handoff;
pub const currentWorkerHint = sched.currentWorkerHint;
