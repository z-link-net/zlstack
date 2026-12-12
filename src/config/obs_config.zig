//! ZLStack 可观测性与监控配置
const std = @import("std");

/// 诊断输出文件默认路径；可经配置覆盖。集中定义避免多处默认值漂移。
pub const DEFAULT_DIAG_PATH = "/tmp/zlstack.diag"; // allow-hardcoded: 可观测性默认落盘路径，可经配置覆盖
/// Prometheus 默认仅监听回环；显式配置 "0.0.0.0" 才对外暴露。
pub const DEFAULT_PROMETHEUS_BIND = "127.0.0.1"; // allow-hardcoded: 安全默认回环地址，可经配置覆盖

/// 可观测性与指标配置
pub const ObservabilityConfig = struct {
    /// 是否开启调试日志
    debug: bool = false,
    /// 是否开启抓包 PCAP
    pcap: bool = false,
    /// 诊断信息输出路径
    diag_path: ?[]const u8 = DEFAULT_DIAG_PATH,
    /// 遇到严重错误立即退出
    fail_fast: bool = true,
    /// 是否开启 Prometheus 性能指标导出
    prometheus_enabled: bool = true,
    /// Prometheus HTTP 监听地址（默认仅回环，显式配置 0.0.0.0 才对外暴露）
    prometheus_bind: []const u8 = DEFAULT_PROMETHEUS_BIND,
    /// Prometheus HTTP 监听端口
    prometheus_port: u16 = 9100,
    /// 跟踪采样率 (1/N，如 64 表示每 64 轮采样 1 次)
    trace_sample_rate: u32 = 64,
};
