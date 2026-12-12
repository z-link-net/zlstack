//! AF_XDP 环形缓冲区结构定义
//! 包含数据环 (RX/TX)、UMEM 环 (Fill/Completion)、镜像环和空闲环
const std = @import("std");

// RX/TX 数据环结构，用于在内核和用户态之间传递数据包描述符
pub const XdpRing = struct {
    producer: *volatile u32, // 生产者索引指针 (内核/用户态共享)
    consumer: *volatile u32, // 消费者索引指针
    desc: [*]std.os.linux.xdp_desc, // 描述符数组 (包含 addr, len, options)
    flags: *volatile u32, // 环标志 (如 XDP_RING_NEED_WAKEUP)
    mask: u32, // 用于索引回环的掩码 (size - 1)
};

// Fill/Completion 环结构，用于在 UMEM 层面传递地址
pub const XdpUmemRing = struct {
    producer: *volatile u32, // 生产者索引指针
    consumer: *volatile u32, // 消费者索引指针
    desc: [*]u64, // UMEM 地址数组 (仅包含 addr)
    flags: *volatile u32, // 环标志
    mask: u32, // 掩码
};

// 镜像描述符，用于在不同环之间同步数据
pub const MirrorDesc = struct {
    addr: u64,
    len: u32,
};

// 镜像环，用于内部高性能数据传输
pub const MirrorRing = struct {
    producer: *volatile u32,
    consumer: *volatile u32,
    desc: [*]MirrorDesc,
    mask: u32,
};

// 空闲环，用于回收已使用的 UMEM 地址
pub const FreeRing = struct {
    published_producer: std.atomic.Value(u32), // 已发布的生产者索引
    consumer: std.atomic.Value(u32), // 消费者索引
    desc: [*]u64, // UMEM 地址数组
    mask: u32,
};

pub const FREE_RING_FLUSH_THRESHOLD: u32 = 1;
pub const FREE_RING_KICK_THRESHOLD: u32 = 1;
