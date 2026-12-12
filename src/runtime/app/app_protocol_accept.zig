//! App 协议 accept ABI：接入、完成事件派发与延迟事件回放。
//!
//! 从 app_protocol_runtime.zig 拆出（ABI 分组）。以 `anytype` 接收运行时。

const std = @import("std");
const zlink = @import("zlink");
const app_protocol_io = @import("app_protocol_io.zig");
const completion = @import("../../core/completion.zig");

pub fn accept(self: anytype, handle: u64) !u64 {
    self.lockProtocol();
    const opaque_conn = acceptLocked(self, handle) catch |err| {
        self.unlockProtocol();
        return err;
    };
    var batch: [16]completion.Completion = undefined;
    var batch_count: usize = 0;
    if (self.completion_fn != null) {
        while (batch_count < batch.len) : (batch_count += 1) {
            batch[batch_count] = self.pollCompletion() orelse break;
        }
    }
    self.unlockProtocol();

    notifyCompletions(self, batch[0..batch_count]);
    return opaque_conn;
}

pub fn acceptLocked(self: anytype, handle: u64) !u64 {
    return app_protocol_io.acceptLocked(self, handle);
}

pub fn notifyCompletions(self: anytype, events: []const completion.Completion) void {
    if (self.completion_fn) |callback| {
        if (self.completion_user_data) |user_data| {
            for (events) |event| callback(user_data, event);
        }
    }
}

pub fn replayDeferredEventsForConn(self: anytype, zconn: zlink.ConnHandle, conn_id: u64) !bool {
    return app_protocol_io.replayDeferredEventsForConn(self, zconn, conn_id);
}
