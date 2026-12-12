//! Lane 派发（lane_dispatch）。
//! 从 app_io_lane.zig 拆分：分布式提交（submit/fanOut/submitWithPressure）与
//! distributor 生命周期。
const std = @import("std");
const descriptor = @import("../../dispatch/descriptor_dispatch.zig");
const spmc = @import("../../utils/spmc_distributor.zig");
const AppIoLane = @import("../app/app_io_lane.zig").AppIoLane;
const LaneErrorAlias = @import("../app/app_io_lane.zig").LaneError;

pub fn submit(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor, worker_count: u16) !u16 {
    try self.assertOwner(owner_id);
    if (!item.valid(self.backend_queue_id, std.math.maxInt(u32))) return error.InvalidDescriptor;
    const worker = try self.flows.choose(item.flow_hash, worker_count);
    if (!self.ingress.push(item)) return error.QueueFull;
    return worker;
}

pub fn submitWithPressure(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor, worker_loads: []const u32) !u16 {
    try self.assertOwner(owner_id);
    if (!item.valid(self.backend_queue_id, std.math.maxInt(u32))) return error.InvalidDescriptor;
    const worker = try self.flows.chooseWithPressure(item.flow_hash, worker_loads);
    if (!self.ingress.push(item)) return error.QueueFull;
    return worker;
}

pub fn fanOut(self: *AppIoLane, item: descriptor.PacketDescriptor, worker_id: u32) bool {
    if (self.distributor) |*d| {
        return d.pushTo(worker_id, item);
    }
    return false;
}

pub fn initDistributor(self: *AppIoLane, allocator: std.mem.Allocator, worker_count: u32) !void {
    self.distributor = try spmc.SpmcDistributor(descriptor.PacketDescriptor).init(allocator, worker_count, 1024);
}

pub fn deinitDistributor(self: *AppIoLane, allocator: std.mem.Allocator) void {
    if (self.distributor) |*d| {
        d.deinit(allocator);
        self.distributor = null;
    }
}
