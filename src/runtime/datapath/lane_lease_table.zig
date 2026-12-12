//! Lane 租约表（lane_lease_table）。
//! 从 app_io_lane.zig 拆分：LeaseToken/LeaseSlot/LeaseHot 类型定义与
//! completion token 绑定/校验。
const std = @import("std");
const binding = @import("../core/binding_snapshot.zig");
const lease_mod = @import("../../io/buffer_lease.zig");
const typed_lease = @import("../../io/lease_state.zig");
const lane_lease_manager = @import("lane_lease_manager.zig");
const app_io_lane = @import("../app/app_io_lane.zig");
const AppIoLane = app_io_lane.AppIoLane;
const LaneError = app_io_lane.LaneError;

pub const LeaseToken = struct {
    const Data = struct {
        owner_cookie: *const anyopaque,
        queue_id: u32,
        buffer_id: u32,
        generation: u32,
        completion_token: *typed_lease.CompletionToken,
    };
    data: Data,
};

pub const LeaseSlot = struct {
    used: bool = false,
    completion_token: typed_lease.CompletionToken = typed_lease.CompletionToken.init(),
    binding_capability: ?binding.BindingCapability = null,
    lease: lease_mod.BufferLease = lease_mod.BufferLease.init(0),
};

pub const LeaseHot = struct {
    used: u8 = 0,
    buffer_id: u32 = 0,
    lease_id: u64 = 0,
    generation: u32 = 0,
};

pub fn bindCompletionToken(self: *const AppIoLane, token: *typed_lease.CompletionToken, buffer_id: u32, generation: u32) LaneError!void {
    return lane_lease_manager.bindCompletionToken(self, token, buffer_id, generation);
}

pub fn validateCompletionToken(self: *const AppIoLane, token: *const typed_lease.CompletionToken, buffer_id: u32, generation: u32) LaneError!void {
    return lane_lease_manager.validateCompletionToken(self, token, buffer_id, generation);
}
