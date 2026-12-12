//! common/version.zig: 跨仓契约身份（daemon 侧唯一定义处）。
//!
//! 存在理由：`zlstack-cli` / `zlwebserver` 等消费方按 `show info`、`show *-json` 的键名口径解析
//! daemon 输出。此前 daemon 不声明自身版本与视图 schema，键名/单位一旦变更，CLI 只能静默按旧口径
//! 渲染（历史缺陷：lend 命中率、raw 映射幽灵命令）。daemon 因此必须下发可比较的身份字段。
//!
//! 变更纪律：任何改变 `show` 输出键名/单位的改动，必须同时 bump `MGMT_SCHEMA` 并同步 CLI 的
//! `EXPECTED_MGMT_SCHEMA`；CLI 在 schema 不一致时输出漂移告警（不改数据，只显式提示）。

const std = @import("std");

/// daemon 版本，与 build.zig.zon 的 `.version` 保持同步。
pub const ZLSTACK_VERSION = "0.1.0";

/// `show` / `show *-json` 文本视图的 schema 标识。
pub const MGMT_SCHEMA = "zlstack.mgmt/v1";

/// `show info` 头部身份行的格式串（键名即跨仓契约，提出来才能被测试锁定）。
/// CLI 的 `probeInstanceIdentity` 按这些字面键名解析，改拼写/顺序就是漂移。
pub const INFO_IDENTITY_FORMAT = "Version: {s}\nMgmtSchema: {s}\nKernel: {s}\nPid: {d}\nZeroCopyConfigured: {}\n";

test "version: show info 契约身份：键名与顺序不得漂移" {
    const testing = std.testing;
    // 整串锁定：键名拼写、顺序、换行一并校验，CLI 解析依赖这些字面键名。
    try testing.expectEqualStrings(
        "Version: {s}\nMgmtSchema: {s}\nKernel: {s}\nPid: {d}\nZeroCopyConfigured: {}\n",
        INFO_IDENTITY_FORMAT,
    );
    // 逐项存活性断言（与上式互补：改格式串时能直接指出是哪个契约键丢了）。
    // 一次性取回各键位置，存活性与顺序断言复用，避免重复 indexOf 扫描。
    const version_pos = std.mem.indexOf(u8, INFO_IDENTITY_FORMAT, "Version:");
    const mgmt_pos = std.mem.indexOf(u8, INFO_IDENTITY_FORMAT, "MgmtSchema:");
    const kernel_pos = std.mem.indexOf(u8, INFO_IDENTITY_FORMAT, "Kernel:");
    try testing.expect(version_pos != null);
    try testing.expect(mgmt_pos != null);
    try testing.expect(kernel_pos != null);
    try testing.expect(std.mem.indexOf(u8, INFO_IDENTITY_FORMAT, "Pid:") != null);
    try testing.expect(std.mem.indexOf(u8, INFO_IDENTITY_FORMAT, "ZeroCopyConfigured:") != null);
    // 身份行在 Kernel 之前：旧版 daemon 无 Version/MgmtSchema，CLI 据此判定“较旧版本”。
    // 上方存活断言已确保三者非空，此处 .? 不可能 panic。
    try testing.expect(version_pos.? < kernel_pos.?);
    try testing.expect(mgmt_pos.? < kernel_pos.?);
}

test "version: 契约身份常量非空且 schema 带版本后缀" {
    const testing = std.testing;
    try testing.expect(ZLSTACK_VERSION.len > 0);
    try testing.expect(std.mem.startsWith(u8, MGMT_SCHEMA, "zlstack.mgmt/"));
    try testing.expect(std.mem.indexOf(u8, MGMT_SCHEMA, "/v") != null);
}
