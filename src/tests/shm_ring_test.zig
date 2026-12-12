//! 共享内存环测试
//! 共享内存 SPSC 环形队列的单线程单元测试与多线程高并发压力测试

const std = @import("std");
const testing = std.testing;
const shm = @import("../common/shm_ring.zig");

test "shm_ring: ShmConnChannel - Basic single-threaded validation" {
    const shm_name = "test_shm_basic";

    // 1. 创建共享内存通道（作为 Daemon）
    var producer = try shm.ShmConnChannel.createOrOpen(shm_name, 1024, true);
    defer {
        producer.close();
        producer.unlink();
    }

    // 2. 打开共享内存通道（作为 App）
    var consumer = try shm.ShmConnChannel.createOrOpen(shm_name, 1024, false);
    defer consumer.close();

    // 验证初始状态
    try testing.expectEqual(@as(usize, 0), producer.rxAvailable());
    try testing.expectEqual(@as(usize, 1024), producer.rxFreeSpace());

    // 3. 测试单字节与批量读写 (RX: Producer -> Consumer)
    const write_data = "Hello Userspace SPSC SHM Ring!";
    const w_bytes = producer.rxWrite(write_data);
    try testing.expectEqual(write_data.len, w_bytes);
    try testing.expectEqual(write_data.len, consumer.rxAvailable());

    var read_buf: [128]u8 = undefined;
    const r_bytes = consumer.rxRead(read_buf[0..w_bytes]);
    try testing.expectEqual(w_bytes, r_bytes);
    try testing.expectEqualStrings(write_data, read_buf[0..r_bytes]);
    try testing.expectEqual(@as(usize, 0), consumer.rxAvailable());

    // 4. 测试回绕 (Wrapping) 情况下的读写
    // 写入 1000 字节，读出 1000 字节，使 write_index 靠近边界
    var dummy: [1000]u8 = undefined;
    @memset(&dummy, 'x');

    const w_dummy = producer.rxWrite(&dummy);
    try testing.expectEqual(@as(usize, 1000), w_dummy);
    const r_dummy = consumer.rxRead(&read_buf);
    try testing.expectEqual(@as(usize, read_buf.len), r_dummy);

    var remaining_read: usize = 1000 - r_dummy;
    while (remaining_read > 0) {
        const next_read = consumer.rxRead(read_buf[0..@min(read_buf.len, remaining_read)]);
        remaining_read -= next_read;
    }

    // 此时已经发生回绕，再写入并读取，校验是否能跨越 capacity 边界工作正常
    const wrap_data = "CrossBoundaryWrappingData";
    const w_wrap = producer.rxWrite(wrap_data);
    try testing.expectEqual(wrap_data.len, w_wrap);

    const r_wrap = consumer.rxRead(read_buf[0..w_wrap]);
    try testing.expectEqual(w_wrap, r_wrap);
    try testing.expectEqualStrings(wrap_data, read_buf[0..r_wrap]);
}

test "shm_ring: ShmConnChannel - High concurrency SPSC stress test" {
    const shm_name = "test_shm_stress";

    var producer = try shm.ShmConnChannel.createOrOpen(shm_name, 4096, true);
    defer {
        producer.close();
        producer.unlink();
    }

    var consumer = try shm.ShmConnChannel.createOrOpen(shm_name, 4096, false);
    defer consumer.close();

    const StressConfig = struct {
        const count = 50_000; // 降压后的短压测规模，避免当前 smoke 被长时间 stress 打爆
    };

    // 生产者线程函数
    const ProducerContext = struct {
        p: *shm.ShmConnChannel,
        fn run(ctx: @This()) void {
            var i: u64 = 0;
            var num_buf: [8]u8 = undefined;
            while (i < StressConfig.count) {
                std.mem.writeInt(u64, &num_buf, i, .little);
                // 循环写入，如果队列满则进行自旋等待
                while (ctx.p.txWrite(&num_buf) == 0) {
                    std.atomic.spinLoopHint();
                }
                i += 1;
            }
        }
    };

    // 消费者线程函数
    const ConsumerContext = struct {
        c: *shm.ShmConnChannel,
        fn run(ctx: @This()) void {
            var expected: u64 = 0;
            var num_buf: [8]u8 = undefined;
            while (expected < StressConfig.count) {
                // 循环读取，如果队列空则自旋等待
                while (ctx.c.txRead(&num_buf) == 0) {
                    std.atomic.spinLoopHint();
                }
                const val = std.mem.readInt(u64, &num_buf, .little);
                if (val != expected) {
                    std.log.err("STRESS TEST ERROR: expected={}, got={}", .{ expected, val });
                    std.process.exit(1);
                }
                expected += 1;
            }
        }
    };

    // 启动多线程进行并发测试
    const p_thread = try std.Thread.spawn(.{}, ProducerContext.run, .{ProducerContext{ .p = &producer }});
    const c_thread = try std.Thread.spawn(.{}, ConsumerContext.run, .{ConsumerContext{ .c = &consumer }});

    p_thread.join();
    c_thread.join();

    try testing.expectEqual(@as(usize, 0), producer.txAvailable());
}
