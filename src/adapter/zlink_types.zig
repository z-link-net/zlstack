// ============================================================================
//! zlink 类型门面
// ============================================================================
//! 应用层 / 控制面 / ABI 层访问 zlink 类型时必须经由本模块，不得直接
//! @import("zlink")。目的：
//! 1. 将 zlink 依赖面收敛为单一枚举点，使边界依赖可见、可审计、可替换；
//! 2. 配合 scripts/gate/audit_app_ipc_deps.sh 的收敛路径：本文件位于
//! src/adapter（ALLOWED_ZLINK_DIRS 内），不属边界违反；下游文件移除
//! 直接 @import("zlink") 后，由 ratchet 机制强制将其移出
//! KNOWN_BOUNDARY_VIOLATIONS 白名单，防止回退。
//! 约定：新增依赖优先以「具体类型」显式别名形式追加；仅当下游 API 直接
//! 暴露/返回 zlink 子命名空间、无法收敛为具体类型时，才追加「命名空间透传」，
//! 并在追加处保留一句说明，便于到期前评估收敛可行性。
const zlink = @import("zlink");

// ============================================================================
// 具体类型（显式别名，下游优先使用）
// ============================================================================
pub const PacketBuf = zlink.buffer.PacketBuf;
pub const ArpCache = zlink.arp.ArpCache;
pub const NeighborCache = zlink.icmpv6.NeighborCache;
pub const RouteTable = zlink.route.RouteTable;
pub const TxFrameMeta = zlink.TxFrameMeta;
pub const ConnHandle = zlink.ConnHandle;
pub const SharedFlowResult = zlink.SharedFlowResult;
pub const Engine = zlink.Engine;
// 报文构造面标量类型（udp_joint_perf_main 逐层封装以太网/IPv4/UDP 头使用）。
pub const Proto = zlink.Proto;
pub const MacAddr = zlink.MacAddr;
pub const Ipv4Addr = zlink.Ipv4Addr;
pub const Port = zlink.Port;

// ============================================================================
// 命名空间透传（下游 API 直接暴露子命名空间，暂不可收敛为具体类型）
// ============================================================================
// arp / icmpv6 / route: net_cache.zig 的共享缓存字段直接持有 zlink 子命名空间
// 下的缓存类型路径，字段类型经类型别名收敛后可改回显式引用。
// buffer: zig_api.zig 的 ABI 调用方直接构造 *zlink.buffer.PacketBuf 指针类型。
// tcp: zig_api.zig 的 zlinkTcp() 直接返回 zlink.tcp 命名空间供调用方查询。
pub const buffer = zlink.buffer;
pub const arp = zlink.arp;
pub const icmpv6 = zlink.icmpv6;
pub const route = zlink.route;
pub const tcp = zlink.tcp;
// udp / ipv4 / ethernet: udp_joint_perf_main 直接调用子命名空间的写函数
// （udp.write / ipv4.write / ipv4.buildHeader / ethernet.buildFrame）与常量
// （ethernet.ETHER_TYPE_IPV4），为过程式 API 而非类型，无法收敛为具体别名。
pub const udp = zlink.udp;
pub const ipv4 = zlink.ipv4;
pub const ethernet = zlink.ethernet;
