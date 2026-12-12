//! 共享内存池测试
//! 共享内存大页池与多线程多路复用环并发压力测试

const std = @import("std");
const testing = std.testing;
const shm = @import("zlstack_abi").shm_pool;
const zabi = @import("zlstack_abi");
const ShmDescriptor = zabi.ipc.ShmDescriptor;

test "shm_pool: ShmPool - Basic operations and memory allocation" {
    // 使用普通的 tmp 路径模拟 HugePage 文件，避免测试环境无大页挂载报错
    const path = "/dev/shm/test_zlstack_shm_pool_basic";
    _ = std.os.linux.unlink(path);

    // 1. 创建共享大页池
    var pool = try shm.ShmPool.createOrOpen(path, 1024, 2048, 128, true);
    defer {
        pool.close();
        pool.unlink();
    }

    // 验证初始化元数据
    try testing.expectEqual(@as(u32, 1024), pool.header.buffer_count);
    try testing.expectEqual(@as(u32, 2048), pool.header.buffer_size);
    try testing.expectEqual(@as(u32, 128), pool.header.ring_capacity);
    // 缓冲索引 0 保留给控制帧，不可分配。
    try testing.expectEqual(@as(u32, 1023), pool.header.free_stack_top);

    // 2. 测试分配、引用与释放
    const b0 = pool.allocBuffer().?;
    try testing.expectEqual(@as(u32, 1), pool.ref_counts[b0].load(.acquire));
    try testing.expectEqual(@as(u32, 1022), pool.header.free_stack_top);

    pool.retainBuffer(b0);
    try testing.expectEqual(@as(u32, 2), pool.ref_counts[b0].load(.acquire));

    pool.releaseBuffer(b0);
    try testing.expectEqual(@as(u32, 1), pool.ref_counts[b0].load(.acquire));
    try testing.expectEqual(@as(u32, 1022), pool.header.free_stack_top);

    pool.releaseBuffer(b0);
    try testing.expectEqual(@as(u32, 0), pool.ref_counts[b0].load(.acquire));
    try testing.expectEqual(@as(u32, 1023), pool.header.free_stack_top); // index 0 remains reserved
}

test "shm_pool: ShmPool - SPMC/MPSC queue stress test with multiple threads" {
    const path = "/dev/shm/test_zlstack_shm_pool_stress";
    _ = std.os.linux.unlink(path);

    var producer_pool = try shm.ShmPool.createOrOpen(path, 1024, 2048, 512, true);
    defer {
        producer_pool.close();
        producer_pool.unlink();
    }

    var consumer_pool = try shm.ShmPool.createOrOpen(path, 1024, 2048, 512, false);
    defer consumer_pool.close();

    const StressConfig = struct {
        const count = 200_000;
        const consumer_threads = 4;
        const producer_threads = 4;
    };

    // 共享的原子变量以验证正确接收的数量
    const State = struct {
        rx_received: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
        tx_received: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    };
    var state = State{};

    // ============================================================================
    // SPMC RX 压力测试：1个 Producer (Daemon), 4个 Consumers (App Workers)
    // ============================================================================

    // 消费者线程函数
    const RxConsumerContext = struct {
        pool: *shm.ShmPool,
        state: *State,
        fn run(ctx: @This()) void {
            var desc: ShmDescriptor = undefined;
            while (ctx.state.rx_received.load(.monotonic) < StressConfig.count) {
                if (ctx.pool.rxPop(&desc)) {
                    _ = ctx.state.rx_received.fetchAdd(1, .monotonic);
                } else {
                    std.atomic.spinLoopHint();
                }
            }
        }
    };

    var rx_consumers: [StressConfig.consumer_threads]std.Thread = undefined;
    for (&rx_consumers) |*t| {
        t.* = try std.Thread.spawn(.{}, RxConsumerContext.run, .{RxConsumerContext{ .pool = &consumer_pool, .state = &state }});
    }

    // 生产者发送
    var i: u32 = 0;
    while (i < StressConfig.count) {
        const desc = ShmDescriptor{
            .conn_id = i,
            .buf_index = 0,
            .offset = 0,
            .len = 100,
            .flags = 0,
        };
        while (!producer_pool.rxPush(desc)) {
            std.atomic.spinLoopHint();
        }
        i += 1;
    }

    for (rx_consumers) |t| {
        t.join();
    }

    try testing.expectEqual(@as(usize, StressConfig.count), state.rx_received.load(.acquire));

    // ============================================================================
    // MPSC TX 压力测试：4个 Producers (App Workers), 1个 Consumer (Daemon)
    // ============================================================================

    // 生产者线程函数
    const TxProducerContext = struct {
        pool: *shm.ShmPool,
        start_id: u32,
        fn run(ctx: @This()) void {
            var j: u32 = 0;
            const my_count = StressConfig.count / StressConfig.producer_threads;
            while (j < my_count) {
                const desc = ShmDescriptor{
                    .conn_id = ctx.start_id + j,
                    .buf_index = 0,
                    .offset = 0,
                    .len = 100,
                    .flags = 0,
                };
                while (!ctx.pool.txPush(desc)) {
                    std.atomic.spinLoopHint();
                }
                j += 1;
            }
        }
    };

    var tx_producers: [StressConfig.producer_threads]std.Thread = undefined;
    for (&tx_producers, 0..) |*t, idx| {
        const start_id = @as(u32, @intCast(idx)) * (StressConfig.count / StressConfig.producer_threads);
        t.* = try std.Thread.spawn(.{}, TxProducerContext.run, .{TxProducerContext{ .pool = &consumer_pool, .start_id = start_id }});
    }

    // 消费者（Daemon）读取
    var tx_count: usize = 0;
    var rx_desc: ShmDescriptor = undefined;
    while (tx_count < StressConfig.count) {
        if (producer_pool.txPop(&rx_desc)) {
            tx_count += 1;
        } else {
            std.atomic.spinLoopHint();
        }
    }

    for (tx_producers) |t| {
        t.join();
    }

    try testing.expectEqual(@as(usize, StressConfig.count), tx_count);
}
