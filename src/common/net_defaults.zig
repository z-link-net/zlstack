//! 兼容用示例网络参数：未显式配置且自动探测失败时使用。
//! 生产部署应显式配置 iface_ip / iface_mac，或确保自动探测成功。
pub const sample_iface_ip = "10.0.0.1"; // allow-hardcoded: compatibility sample, auto-detected/overridable
pub const sample_iface_ip_u32: u32 = 0x0A000001;
pub const sample_iface_mac = "02:00:00:00:00:01";
pub const sample_iface_mac_bytes = [6]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 };
