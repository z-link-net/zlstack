//! TOML 配置键校验层（从 config.zig 抽离）
//!
//! 职责：把用户提供的 TOML 键与目标 schema 结构体字段逐一比对，暴露内置解析器
//! 会静默丢弃的未知键（如把 `prometheus_bind` 写错层级时会悄悄回落默认值）。
//!
//! 设计约束：本模块只依赖 `std` 与 `toml`，对 schema 类型泛型化（`comptime Schema`），
//! 不 `@import("config")`，从而与 config.zig 保持单向依赖，避免 config↔子模块循环 import。

const std = @import("std");
const toml = @import("toml");

/// 供部署脚本（`scripts/ops/start_af_xdp.sh` 用 awk 直读）消费、daemon 不认识的键。
/// 它们出现在仓库自带 `zlstack.toml` 中，不应被报为拼写错误。
fn isScriptOwnedTomlKey(path: []const u8, key: []const u8) bool {
    if (path.len == 0 and std.mem.eql(u8, key, "topology")) return true;
    return std.mem.eql(u8, path, "global.") and std.mem.eql(u8, key, "optimize");
}

fn tomlStructHasField(comptime T: type, name: []const u8) bool {
    inline for (std.meta.fields(T)) |f| {
        if (std.mem.eql(u8, f.name, name)) return true;
    }
    return false;
}

fn checkTomlValue(alloc: std.mem.Allocator, value: *toml.Value, comptime T: type, path: []const u8, unknown: *usize) void {
    switch (@typeInfo(T)) {
        .optional => |opt| checkTomlValue(alloc, value, opt.child, path, unknown),
        .@"struct" => {
            if (value.* == .table) checkTomlKeys(alloc, value.table, T, path, unknown);
        },
        .pointer => |ptr| {
            if (@typeInfo(ptr.child) != .@"struct") return;
            if (value.* == .array) {
                for (value.array.items) |*item| checkTomlValue(alloc, item, ptr.child, path, unknown);
            }
        },
        else => {},
    }
}

/// 逐个比对 TOML 键与目标结构体字段，对无归属的键告警。
/// 内置解析器会把未知键静默丢弃，因此 `prometheus_bind` 之类写错位置时
/// 会悄悄回落到默认值——这类问题只能靠显式比对暴露。
fn checkTomlKeys(alloc: std.mem.Allocator, table: *toml.Table, comptime T: type, path: []const u8, unknown: *usize) void {
    var it = table.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        if (tomlStructHasField(T, key) or isScriptOwnedTomlKey(path, key)) continue;
        unknown.* += 1;
        std.log.warn("config: unknown TOML key '{s}{s}' has no effect", .{ path, key });
    }

    inline for (std.meta.fields(T)) |f| {
        if (table.getPtr(f.name)) |child| {
            // OOM 仅使告警路径降级；保留父路径前缀。
            const child_path = std.fmt.allocPrint(alloc, "{s}{s}.", .{ path, f.name }) catch path;
            checkTomlValue(alloc, child, f.type, child_path, unknown);
        }
    }
}

/// 未知键默认仅告警；`strict`（由调用方依据 `ZLSTACK_CONFIG_STRICT` 求得）为真时
/// 升级为硬失败，供 CI/生产门禁捕获配置拼写错误。
/// `Schema` 为目标配置结构体类型（config.zig 传入其 `TomlConfig`）。
pub fn reportUnknownKeys(alloc: std.mem.Allocator, data: []const u8, comptime Schema: type, strict: bool) !void {
    var parser = toml.Parser(toml.Table).init(alloc);
    defer parser.deinit();

    // 语法错误由随后的强类型解析统一报错，此处不重复。
    var result = parser.parseString(data) catch return;
    defer result.deinit();

    var unknown: usize = 0;
    checkTomlKeys(result.arena.allocator(), &result.value, Schema, "", &unknown);
    if (unknown == 0) return;

    if (!strict) return;

    std.log.err("config: rejecting {d} unknown TOML key(s) (ZLSTACK_CONFIG_STRICT)", .{unknown});
    return error.UnknownConfigKey;
}
