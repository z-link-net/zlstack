//! 后端批量释放钩子（不改 PacketBuf ABI）。
//! DPDK 等后端可注册与单个 free_cb 匹配的批量回收函数；
//! 未注册（如 AF_XDP）时调用方保持逐包释放语义。
const zlink = @import("zlink");

pub const OneFn = *const fn (*zlink.buffer.PacketBuf) void;
pub const BulkFn = *const fn ([]*zlink.buffer.PacketBuf) void;

pub var one: ?OneFn = null;
pub var bulk: ?BulkFn = null;

pub fn register(one_fn: OneFn, bulk_fn: BulkFn) void {
    one = one_fn;
    bulk = bulk_fn;
}
