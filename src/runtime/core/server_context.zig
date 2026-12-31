//! 守护进程级 ServerContext：收敛 runtime/bootstrap 层原本散落的模块级全局状态。
//!
//! 唯一实例由 bootstrap.zig 持有（`g_server_context`），行为上等价于旧的四散全局：
//! `g_runtime` / `g_runtime_ready` / `init_lock` / `g_control_plane_io_group`（4→1）。
//! 后续阶段按域把更多 daemon 级句柄迁入（配置快照、注册表、IO 平面等），
//! 并最终把 context 作为参数传入 pipeline/worker，为同进程多实例打基础。
const std = @import("std");
const config_mod = @import("../../config.zig");
const runtime = @import("runtime.zig");
const control_plane_io_group = @import("../../controlplane/control_plane_io_group.zig");

pub const ServerContext = struct {
    /// 生效配置快照指针（daemon 在 config.load 之后注入 `&config.global`）。
    /// 未注入时 `config()` 回退到进程级 `config.global`，保持单测/嵌入旧行为。
    cfg: ?*config_mod.Config = null,
    /// 运行时实例：init 完成后发布，shutdown 末尾清空。
    runtime: ?runtime.StackRuntime = null,
    /// `runtime` 的发布门闸。结构体会在此标志释放之前复制到全局，
    /// 因此任何观察到 `true` 的线程都能看到已完整发布的值
    /// （不会出现可选项的撕裂或迟到读取）。
    runtime_ready: std.atomic.Value(bool) = .init(false),
    /// 单次初始化互斥（cmpxchgWeak 自旋）。
    init_lock: std.atomic.Value(bool) = .init(false),
    /// daemon 级控制面 Io.Group：承载采样周期任务与控制面低频维护任务
    /// （Stale Runtime 检测/恢复），取代专用线程 + nanosleep 忙等。
    control_plane_io_group: ?control_plane_io_group.ControlPlaneIoGroup = null,

    /// 注入生效配置快照指针（生命周期由调用方保证覆盖 context 使用期）。
    pub fn installConfig(self: *ServerContext, cfg: *config_mod.Config) void {
        self.cfg = cfg;
    }

    /// 读取当前生效配置：优先注入的快照，否则回退到进程级 config.global。
    pub fn config(self: *const ServerContext) *const config_mod.Config {
        return self.cfg orelse &config_mod.global;
    }

    /// 可变配置指针：仅测试/临时探测路径使用；热路径应经 config() 只读访问。
    pub fn configMut(self: *ServerContext) *config_mod.Config {
        return self.cfg orelse &config_mod.global;
    }
};

test "server_context: config() falls back to global and honors installConfig" {
    var ctx = ServerContext{};
    try std.testing.expectEqual(@as(*const config_mod.Config, &config_mod.global), ctx.config());
    var injected = config_mod.Config{};
    ctx.installConfig(&injected);
    try std.testing.expectEqual(@as(*const config_mod.Config, &injected), ctx.config());
    injected.backend = .tap;
    try std.testing.expectEqual(config_mod.BackendKind.tap, ctx.configMut().backend);
}
