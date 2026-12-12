//! zlstack 简易 TOML 解析器
//! 支持解析 [section] 和 key = value 语法，值支持字符串、整数、布尔和浮点数

const std = @import("std");

// TOML 值的联合类型
pub const TomlValue = union(enum) {
    string: []const u8,
    integer: i64,
    boolean: bool,
    float: f64,
};

// TOML 表（section 内的键值对映射）
pub const TomlTable = std.StringHashMap(TomlValue);
// TOML 数据（section 名到表的映射）
pub const TomlData = std.StringHashMap(TomlTable);

// 解析 TOML 格式的字符串内容
pub fn parse(allocator: std.mem.Allocator, content: []const u8) !TomlData {
    var data = TomlData.init(allocator);
    errdefer {
        var it = data.iterator();
        while (it.next()) |entry| {
            var table = entry.value_ptr.*;
            table.deinit();
        }
        data.deinit();
    }

    var current_section_name: []const u8 = "default";
    var lines = std.mem.splitScalar(u8, content, '\n');

    while (lines.next()) |line| {
        const trimmed = std.mem.trim(u8, line, " \t\r");
        if (trimmed.len == 0 or trimmed[0] == '#') continue;

        if (trimmed[0] == '[' and trimmed[trimmed.len - 1] == ']') {
            current_section_name = trimmed[1 .. trimmed.len - 1];
            if (!data.contains(current_section_name)) {
                try data.put(current_section_name, TomlTable.init(allocator));
            }
            continue;
        }

        var kv = std.mem.splitScalar(u8, trimmed, '=');
        const key = std.mem.trim(u8, kv.next() orelse continue, " \t");
        const val_str = std.mem.trim(u8, kv.next() orelse continue, " \t");

        if (!data.contains(current_section_name)) {
            try data.put(current_section_name, TomlTable.init(allocator));
        }
        var table = data.getPtr(current_section_name).?;

        const value = try parseValue(val_str);
        try table.put(key, value);
    }

    return data;
}

// 解析单个 TOML 值（按字符串、布尔、整数、浮点数的顺序尝试）
fn parseValue(s: []const u8) !TomlValue {
    if (s.len >= 2 and s[0] == '"' and s[s.len - 1] == '"') {
        return TomlValue{ .string = s[1 .. s.len - 1] };
    }
    if (std.mem.eql(u8, s, "true")) return TomlValue{ .boolean = true };
    if (std.mem.eql(u8, s, "false")) return TomlValue{ .boolean = false };

    if (std.fmt.parseInt(i64, s, 10)) |v| {
        return TomlValue{ .integer = v };
    } else |_| {}

    if (std.fmt.parseFloat(f64, s)) |v| {
        return TomlValue{ .float = v };
    } else |_| {}

    return TomlValue{ .string = s };
}

// 释放 TOML 数据的所有资源
pub fn deinit(data: *TomlData) void {
    var it = data.iterator();
    while (it.next()) |entry| {
        var table = entry.value_ptr.*;
        table.deinit();
    }
    data.deinit();
}
