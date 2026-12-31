//! zig_api_port.zig — zlstack ABI 端口注册/注销接口
//
//! Task 7.2: 从 zig_api.zig 拆出的 AF_XDP 端口注册/注销函数。
//! 全部为 config_mod + af_xdp 的薄包装，无内部状态依赖，
//! 由 zig_api.zig re-export 以保持 ABI 表面不变。

const config_access = @import("../config_access.zig");
const af_xdp = @import("../backend/af_xdp/main.zig");
const swallowed = @import("../common/swallowed.zig");

/// 注册显式端口（客户端端口）
pub fn registerPort(port: u16) !void {
    if (config_access.get().backend != .af_xdp) return error.NotSupported;
    try af_xdp.registerExplicitPort(port);
}

/// 向守护进程拥有的 ingress 面注册端口，而不在全局
/// 协议运行时中创建监听器。AppRuntime 拥有该监听器；
/// 此函数仅让 RSS/XDP 将报文投递给 zlstackd 的 IO 工作线程。
pub fn registerIngressPort(port: u16) !void {
    if (config_access.get().backend != .af_xdp) return;
    if (!af_xdp.updateXdpConfig(port, config_access.get().af_xdp_queue_count, config_access.get().af_xdp_queue)) {
        return error.BackendUnavailable;
    }
    try af_xdp.registerPort(port);
    errdefer af_xdp.unregisterPort(port) catch {
        swallowed.note(.abi_best_effort);
    };
    try af_xdp.ensurePortRedirectRegistered(port);
    if (!af_xdp.waitForDataPlaneReady(config_access.get().data_plane_ready_timeout_ms)) return error.BackendUnavailable;
}

/// 注册 UDP 入向端口
pub fn registerUdpIngressPort(port: u16) !void {
    if (config_access.get().backend != .af_xdp) return;
    if (!af_xdp.updateXdpConfig(port, config_access.get().af_xdp_queue_count, config_access.get().af_xdp_queue)) return error.BackendUnavailable;
    try af_xdp.registerUdpPort(port);
    errdefer af_xdp.unregisterUdpPort(port) catch {
        swallowed.note(.abi_best_effort);
    };
    try af_xdp.ensurePortRedirectRegistered(port);
    if (!af_xdp.waitForDataPlaneReady(config_access.get().data_plane_ready_timeout_ms)) return error.BackendUnavailable;
}

/// 注销 UDP 入向端口
pub fn unregisterUdpIngressPort(port: u16) !void {
    if (config_access.get().backend != .af_xdp) return;
    try af_xdp.unregisterUdpPort(port);
}

/// 注销入向端口
pub fn unregisterIngressPort(port: u16) !void {
    if (config_access.get().backend != .af_xdp) return;
    try af_xdp.unregisterPort(port);
}

/// 注销显式端口
pub fn unregisterPort(port: u16) !void {
    if (config_access.get().backend != .af_xdp) return error.NotSupported;
    try af_xdp.unregisterExplicitPort(port);
}
