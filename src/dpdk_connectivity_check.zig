// debug-print-surface: 独立 DPDK 连通性检查器的产品输出。
//! zlstack: DPDK 模式网络连通性验证程序
//!
//! 验证流程：
//! 1. 初始化 DPDK EAL、内存池及网络端口
//! 2. 获取端口链路状态及本地 MAC 地址
//! 3. 构造 ARP 广播探测报文并通过 DPDK 发送到物理网络
//! 4. 轮询接收网络中的到达数据包并解析 Ethernet/ARP/IP 头部
//! 5. 统计 TX/RX 报文数与字节数，输出连通性判定结果

const std = @import("std");
const build_options = @import("build_options");
const os_compat = @import("common/os_compat.zig");
const is_dpdk = std.mem.eql(u8, build_options.backend, "dpdk");

pub fn main() !void {
    std.debug.print("=====================================================\n", .{});
    std.debug.print("       ZLStack DPDK 模式网络连通性验证程序\n", .{});
    std.debug.print("=====================================================\n", .{});

    if (!is_dpdk) {
        std.debug.print("错误: 本二进制未开启 DPDK 编译选项 (-Ddriver=dpdk / -Dbackend=dpdk)\n", .{});
        return;
    }

    const dpdk = @import("backend/dpdk/main.zig");
    const dpdk_init = @import("backend/dpdk/init.zig");

    std.debug.print("[1/5] 正在初始化 DPDK 后端与 EAL 环境...\n", .{});
    dpdk.init() catch |err| {
        std.debug.print("DPDK 初始化失败: {any}\n", .{err});
        return err;
    };
    defer dpdk.deinit();

    std.debug.print("[2/5] 正在检测 DPDK 端口与链路状态...\n", .{});
    const port_id = dpdk_init.findPortByName("ens16f0") orelse 0;
    const port_info = dpdk_init.getPortInfo(port_id) orelse {
        std.debug.print("未获取到端口 {} 信息\n", .{port_id});
        return error.PortNotFound;
    };

    const mac = port_info.mac_addr;
    std.debug.print("      -> 端口 ID: {}\n", .{port_id});
    std.debug.print("      -> 本地 MAC: {x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}\n", .{
        mac[0], mac[1], mac[2], mac[3], mac[4], mac[5],
    });
    std.debug.print("      -> 链路状态: {s}\n", .{if (port_info.link_up) "UP (已连接)" else "DOWN / UNKNOWN"});

    std.debug.print("[3/5] 构造 ARP 探测报文 (查询 192.168.2.31)...\n", .{});
    var arp_buf: [60]u8 = undefined;
    @memset(&arp_buf, 0);

    // 以太网头部 (14 字节)
    @memset(arp_buf[0..6], 0xFF); // 目的 MAC: FF:FF:FF:FF:FF:FF (广播)
    @memcpy(arp_buf[6..12], &mac); // 源 MAC
    arp_buf[12] = 0x08; // EtherType: ARP (0x0806)
    arp_buf[13] = 0x06;

    // ARP 头部 (28 字节)
    arp_buf[14] = 0x00; // Hardware type: Ethernet (1)
    arp_buf[15] = 0x01;
    arp_buf[16] = 0x08; // Protocol type: IPv4 (0x0800)
    arp_buf[17] = 0x00;
    arp_buf[18] = 0x06; // Hardware size: 6
    arp_buf[19] = 0x04; // Protocol size: 4
    arp_buf[20] = 0x00; // Opcode: Request (1)
    arp_buf[21] = 0x01;
    @memcpy(arp_buf[22..28], &mac); // Sender MAC
    arp_buf[28] = 192; // Sender IP: 192.168.2.148
    arp_buf[29] = 168;
    arp_buf[30] = 2;
    arp_buf[31] = 148;
    @memset(arp_buf[32..38], 0x00); // Target MAC (0)
    arp_buf[38] = 192; // Target IP: 192.168.2.31
    arp_buf[39] = 168;
    arp_buf[40] = 2;
    arp_buf[41] = 31;

    std.debug.print("[4/5] 通过 DPDK txBurst 发送探测报文...\n", .{});
    var tx_ok = false;
    for (0..3) |_| {
        const sent = dpdk.send(&arp_buf) catch |err| blk: {
            std.debug.print("发送出错: {any}\n", .{err});
            break :blk 0;
        };
        if (sent > 0) {
            std.debug.print("      -> 成功发出 ARP 报文 (包数: {} 个, 大小: {} 字节)\n", .{ sent, arp_buf.len });
            tx_ok = true;
            break;
        }
        os_compat.time.sleepMs(100);
    }

    if (!tx_ok) {
        std.debug.print("警告: 3 次尝试发送未成功\n", .{});
    }

    std.debug.print("[5/5] 正在通过 DPDK rxBurst 轮询接收网络报文 (持续 3 秒)...\n", .{});
    var rx_buf: [2048]u8 = undefined;
    var received_count: usize = 0;
    var arp_reply_received = false;
    const start_time = os_compat.time.milliTimestamp();

    while (os_compat.time.milliTimestamp() - start_time < 3000) {
        const n = dpdk.recv(&rx_buf) catch 0;
        if (n > 0) {
            received_count += 1;
            if (n >= 14) {
                const eth_type = (@as(u16, rx_buf[12]) << 8) | rx_buf[13];
                const src_mac = rx_buf[6..12];
                if (received_count <= 5 or eth_type == 0x0806) {
                    std.debug.print("      [RX 包 #{}] 长度: {}B | EtherType: 0x{X:0>4} | 源 MAC: {x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}\n", .{
                        received_count, n,          eth_type,
                        src_mac[0],     src_mac[1], src_mac[2],
                        src_mac[3],     src_mac[4], src_mac[5],
                    });
                }
                if (eth_type == 0x0806 and n >= 42) {
                    // ARP 报文
                    const op = (@as(u16, rx_buf[20]) << 8) | rx_buf[21];
                    const sip = rx_buf[28..32];
                    std.debug.print("         -> 收到 ARP 包 (Opcode={}, 源 IP={}.{}.{}.{})\n", .{
                        op, sip[0], sip[1], sip[2], sip[3],
                    });
                    if (op == 2 and sip[0] == 192 and sip[1] == 168 and sip[2] == 2 and sip[3] == 31) {
                        arp_reply_received = true;
                        std.debug.print("         ⭐️ 命中 192.168.2.31 的 ARP 回应！\n", .{});
                    }
                }
            }
        }
        os_compat.time.sleepMs(1);
    }

    const st = dpdk.stats();
    std.debug.print("=====================================================\n", .{});
    std.debug.print("DPDK 统计数据: TX 包数={}, RX 包数={}, TX 字节={}, RX 字节={}\n", .{
        st.tx_pkts, st.rx_pkts, st.tx_bytes, st.rx_bytes,
    });

    if (tx_ok and (received_count > 0 or st.rx_pkts > 0)) {
        std.debug.print("✅ 验证结果: DPDK 网络连通性测试通过！\n", .{});
        std.debug.print("   - EAL 驱动加载: 正常\n", .{});
        std.debug.print("   - 发包 (TX Burst): 正常\n", .{});
        std.debug.print("   - 收包 (RX Burst): 正常 (收到 {} 个网络报文)\n", .{received_count});
        if (arp_reply_received) {
            std.debug.print("   - 端到端 ARP 回应 (192.168.2.31): 握手成功\n", .{});
        }
    } else if (tx_ok) {
        std.debug.print("⚠️ 验证结果: DPDK 发包正常，收包超时 (收到 0 个报文)\n", .{});
    } else {
        std.debug.print("❌ 验证结果: DPDK 连通性测试未通过\n", .{});
    }
    std.debug.print("=====================================================\n", .{});
}
