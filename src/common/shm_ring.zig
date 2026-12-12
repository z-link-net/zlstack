//! shm_ring.zig（历史 / 已弃用）
//! 注意：生产数据面与跨进程 IPC 已全面统一收敛至 zlstack-abi/src/shm_pool.zig。
//! 本文件仅作为历史参考与早期测试固件保留。
//
//! 内存布局设计（ cache line 对齐以避免伪共享）：
//! ┌───────────────────────────────────────────────────────────┐
//! │ rx_write_index (64B 对齐) - Daemon 写，App 读             │
//! ├───────────────────────────────────────────────────────────┤
//! │ rx_read_index  (64B 对齐) - App 写，Daemon 读             │
//! ├───────────────────────────────────────────────────────────┤
//! │ tx_write_index (64B 对齐) - App 写，Daemon 读             │
//! ├───────────────────────────────────────────────────────────┤
//! │ tx_read_index  (64B 对齐) - Daemon 写，App 读             │
//! ├───────────────────────────────────────────────────────────┤
//! │ capacity / mask (64B 对齐) - 常量字段                    │
//! ├───────────────────────────────────────────────────────────┤
//! │ RX Data Buffer (capacity 字节)                            │
//! ├───────────────────────────────────────────────────────────┤
//! │ TX Data Buffer (capacity 字节)                            │
//! └───────────────────────────────────────────────────────────┘

const std = @import("std");
const os_paths = @import("os_paths.zig");

/// 共享内存通道头部元数据
pub const ShmConnHeader = extern struct {
    // RX 环指针（Daemon -> App）
    rx_write_index: std.atomic.Value(u64) align(64),
    rx_read_index: std.atomic.Value(u64) align(64),

    // TX 环指针（App -> Daemon）
    tx_write_index: std.atomic.Value(u64) align(64),
    tx_read_index: std.atomic.Value(u64) align(64),

    // 常量信息
    capacity: u64 align(64),
    mask: u64,
};

/// 共享内存通道实例
pub const ShmConnChannel = struct {
    fd: i32,
    name: []const u8,
    mapped_size: usize,
    ptr: *ShmConnHeader,
    rx_buffer: []u8,
    tx_buffer: []u8,

    const Self = @This();

    /// 创建或打开共享内存通道
    /// is_creator: 是否为创建者（Daemon 设为 true，App 设为 false）
    pub fn createOrOpen(name: []const u8, capacity: u64, is_creator: bool) !Self {
        // 校验容量必须为 2 的幂
        if (capacity == 0 or (capacity & (capacity - 1)) != 0) {
            return error.InvalidCapacity;
        }

        // 构造 /dev/shm 路径
        var path_buf: [128:0]u8 = undefined;
        const path = try std.fmt.bufPrintZ(&path_buf, os_paths.dev_shm_prefix_fmt, .{name});

        const O_RDWR: u32 = 2;
        const O_CREAT: u32 = 64;
        var flags: u32 = O_RDWR;
        if (is_creator) {
            flags |= O_CREAT;
        }

        const mode: u16 = 0o666;
        const fd_raw = std.os.linux.open(path.ptr, @bitCast(flags), mode);
        const errno = std.os.linux.errno(fd_raw);
        if (errno != .SUCCESS) {
            std.log.err("shm_open failed for {s}, errno: {any}", .{ path, errno });
            return error.OpenFailed;
        }
        const fd: i32 = @intCast(fd_raw);

        const header_size = @sizeOf(ShmConnHeader);
        const mapped_size = header_size + @as(usize, capacity) * 2;

        if (is_creator) {
            // 使用 ftruncate 设定共享内存文件大小
            const rc = std.os.linux.syscall2(std.os.linux.SYS.ftruncate, @intCast(fd), mapped_size);
            if (std.os.linux.errno(rc) != .SUCCESS) {
                _ = std.os.linux.close(fd);
                return error.TruncateFailed;
            }
        }

        // 执行 mmap 内存映射
        const mmap_ptr = std.posix.mmap(
            null,
            mapped_size,
            .{ .READ = true, .WRITE = true },
            .{ .TYPE = .SHARED },
            fd,
            0,
        ) catch |err| {
            _ = std.os.linux.close(fd);
            return err;
        };

        const header: *ShmConnHeader = @ptrCast(@alignCast(mmap_ptr.ptr));
        if (is_creator) {
            // 初始化头部元数据
            header.rx_write_index = std.atomic.Value(u64).init(0);
            header.rx_read_index = std.atomic.Value(u64).init(0);
            header.tx_write_index = std.atomic.Value(u64).init(0);
            header.tx_read_index = std.atomic.Value(u64).init(0);
            header.capacity = capacity;
            header.mask = capacity - 1;
        }

        const rx_buf_ptr = mmap_ptr.ptr + header_size;
        const tx_buf_ptr = rx_buf_ptr + capacity;

        const name_buf = try std.heap.c_allocator.alloc(u8, name.len);
        @memcpy(name_buf, name);

        return Self{
            .fd = fd,
            .name = name_buf,
            .mapped_size = mapped_size,
            .ptr = header,
            .rx_buffer = rx_buf_ptr[0..capacity],
            .tx_buffer = tx_buf_ptr[0..capacity],
        };
    }

    /// 销毁并断开共享内存通道映射
    pub fn close(self: *Self) void {
        const mmap_slice = @as([*]align(std.heap.page_size_min) u8, @ptrCast(@alignCast(self.ptr)))[0..self.mapped_size];
        std.posix.munmap(mmap_slice);
        _ = std.os.linux.close(self.fd);
        std.heap.c_allocator.free(self.name);
    }

    /// 从共享内存中 unlink 清理对应的临时文件
    pub fn unlink(self: *Self) void {
        var path_buf: [128:0]u8 = undefined;
        const path = std.fmt.bufPrintZ(&path_buf, os_paths.dev_shm_prefix_fmt, .{self.name}) catch return;
        _ = std.os.linux.unlink(path.ptr);
    }

    // ============================================================================
    // RX Ring 操作 (Daemon -> App)
    // ============================================================================

    /// RX 环写入（仅 Daemon 调用）
    pub fn rxWrite(self: *Self, data: []const u8) usize {
        const w = self.ptr.rx_write_index.load(.monotonic);
        const r = self.ptr.rx_read_index.load(.acquire); // 读屏障，获取最新读指针

        const free_space = self.ptr.capacity - (w - r);
        const write_len = @min(free_space, data.len);
        if (write_len == 0) return 0;

        const write_pos = w & self.ptr.mask;
        if (write_pos + write_len <= self.ptr.capacity) {
            @memcpy(self.rx_buffer[write_pos .. write_pos + write_len], data[0..write_len]);
        } else {
            const first_part = self.ptr.capacity - write_pos;
            @memcpy(self.rx_buffer[write_pos .. write_pos + first_part], data[0..first_part]);
            @memcpy(self.rx_buffer[0 .. write_len - first_part], data[first_part..write_len]);
        }

        // 写入屏障，保证数据完全落盘后更新写指针
        self.ptr.rx_write_index.store(w + write_len, .release);
        return write_len;
    }

    /// RX 环读取（仅 App 调用）
    pub fn rxRead(self: *Self, out: []u8) usize {
        const r = self.ptr.rx_read_index.load(.monotonic);
        const w = self.ptr.rx_write_index.load(.acquire); // 读屏障，获取最新写指针

        const available = w - r;
        const read_len = @min(available, out.len);
        if (read_len == 0) return 0;

        const read_pos = r & self.ptr.mask;
        if (read_pos + read_len <= self.ptr.capacity) {
            @memcpy(out[0..read_len], self.rx_buffer[read_pos .. read_pos + read_len]);
        } else {
            const first_part = self.ptr.capacity - read_pos;
            @memcpy(out[0..first_part], self.rx_buffer[read_pos .. read_pos + first_part]);
            @memcpy(out[first_part..read_len], self.rx_buffer[0 .. read_len - first_part]);
        }

        // 读取屏障，保证数据拷贝完成后才更新读指针
        self.ptr.rx_read_index.store(r + read_len, .release);
        return read_len;
    }

    pub fn rxAvailable(self: *const Self) usize {
        const w = self.ptr.rx_write_index.load(.monotonic);
        const r = self.ptr.rx_read_index.load(.monotonic);
        return w - r;
    }

    pub fn rxFreeSpace(self: *const Self) usize {
        const w = self.ptr.rx_write_index.load(.monotonic);
        const r = self.ptr.rx_read_index.load(.monotonic);
        return self.ptr.capacity - (w - r);
    }

    // ============================================================================
    // TX Ring 操作 (App -> Daemon)
    // ============================================================================

    /// TX 环写入（仅 App 调用）
    pub fn txWrite(self: *Self, data: []const u8) usize {
        const w = self.ptr.tx_write_index.load(.monotonic);
        const r = self.ptr.tx_read_index.load(.acquire); // 读屏障，获取最新读指针

        const free_space = self.ptr.capacity - (w - r);
        const write_len = @min(free_space, data.len);
        if (write_len == 0) return 0;

        const write_pos = w & self.ptr.mask;
        if (write_pos + write_len <= self.ptr.capacity) {
            @memcpy(self.tx_buffer[write_pos .. write_pos + write_len], data[0..write_len]);
        } else {
            const first_part = self.ptr.capacity - write_pos;
            @memcpy(self.tx_buffer[write_pos .. write_pos + first_part], data[0..first_part]);
            @memcpy(self.tx_buffer[0 .. write_len - first_part], data[first_part..write_len]);
        }

        // 写入屏障
        self.ptr.tx_write_index.store(w + write_len, .release);
        return write_len;
    }

    /// TX 环读取（仅 Daemon 调用）
    pub fn txRead(self: *Self, out: []u8) usize {
        const r = self.ptr.tx_read_index.load(.monotonic);
        const w = self.ptr.tx_write_index.load(.acquire); // 读屏障，获取最新写指针

        const available = w - r;
        const read_len = @min(available, out.len);
        if (read_len == 0) return 0;

        const read_pos = r & self.ptr.mask;
        if (read_pos + read_len <= self.ptr.capacity) {
            @memcpy(out[0..read_len], self.tx_buffer[read_pos .. read_pos + read_len]);
        } else {
            const first_part = self.ptr.capacity - read_pos;
            @memcpy(out[0..first_part], self.tx_buffer[read_pos .. read_pos + first_part]);
            @memcpy(out[first_part..read_len], self.tx_buffer[0 .. read_len - first_part]);
        }

        // 读取屏障
        self.ptr.tx_read_index.store(r + read_len, .release);
        return read_len;
    }

    pub fn txAvailable(self: *const Self) usize {
        const w = self.ptr.tx_write_index.load(.monotonic);
        const r = self.ptr.tx_read_index.load(.monotonic);
        return w - r;
    }

    pub fn txFreeSpace(self: *const Self) usize {
        const w = self.ptr.tx_write_index.load(.monotonic);
        const r = self.ptr.tx_read_index.load(.monotonic);
        return self.ptr.capacity - (w - r);
    }
};
