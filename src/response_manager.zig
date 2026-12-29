// Copyright 2025 Lukas Lalinsky
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

const std = @import("std");
const xsync = @import("xsync");
const Io = std.Io;
const io_util = @import("io_util.zig");
const Allocator = std.mem.Allocator;
const Message = @import("message.zig").Message;
const MessageList = @import("message.zig").MessageList;
const Subscription = @import("subscription.zig").Subscription;
const MsgHandler = @import("subscription.zig").MsgHandler;
const inbox = @import("inbox.zig");
const nuid = @import("nuid.zig");
const Connection = @import("connection.zig").Connection;
const ConnectionError = @import("connection.zig").ConnectionError;

const log = @import("log.zig").log;

const SingleResponseResult = struct {
    msg: ?*Message = null,
    /// The request's subject (owned), so a permission violation the server names can fail
    /// the requests sent to it, instead of leaving them to time out (see `refuse`).
    subject: []u8 = &.{},
    refused: bool = false,
};

const MultiResponseResult = struct {
    msgs: MessageList = .{},
};

const ResponseResult = union(enum) {
    single: SingleResponseResult,
    multi: MultiResponseResult,
};

pub const RequestHandle = struct {
    rid: u64,
};

// "<prefix>.{22-char-nuid}." at its longest. The reply prefix lives in an
// inline buffer, so the prefix is bounded by inbox.max_prefix_len rather than
// allocated; the default "_INBOX" uses 30 of these bytes.
const INBOX_PREFIX_LEN = inbox.max_prefix_len + 1 + nuid.NUID_TOTAL_LEN + 1;

pub const ResponseManager = struct {
    allocator: Allocator,
    io: Io,

    /// The connection's inbox prefix, without its trailing dot. Borrowed from
    /// ConnectionOptions, which the caller keeps alive, like `name` and `user`.
    inbox_prefix: []const u8 = inbox.default_prefix,

    resp_sub_prefix_buf: [INBOX_PREFIX_LEN]u8 = undefined,
    resp_sub_prefix: []u8 = &.{},

    resp_mux: ?*Subscription = null,

    // Single shared sync primitives instead of per-request
    // NOTE: If the shared condition variable becomes a performance bottleneck due to
    // "thundering herd" effects with many concurrent requests, we can optimize by
    // storing per-request condition variables in the pending_responses map and
    // signaling only the specific waiting fiber. This trades memory for CPU efficiency.
    pending_mutex: xsync.Mutex = .init,
    pending_condition: xsync.Condition = .init,
    is_closed: bool = false,

    // Map of rid -> result
    pending_responses: std.AutoHashMapUnmanaged(u64, ResponseResult) = .{},

    // Request ID generation state (simple counter)
    rid_counter: u64 = 0,

    pub fn init(allocator: Allocator, io: Io, inbox_prefix: []const u8) ResponseManager {
        return ResponseManager{
            .allocator = allocator,
            .io = io,
            .inbox_prefix = inbox_prefix,
        };
    }

    pub fn deinit(self: *ResponseManager) void {
        // Mark the manager closed and detach the subscription under the
        // lock, but stop the subscription outside of it: sub.deinit() joins
        // the response handler task, and the handler acquires pending_mutex,
        // so holding it across the join can deadlock. Once is_closed is set,
        // a still-running handler drops any response it delivers.
        self.pending_mutex.lockUncancelable(self.io);
        self.is_closed = true;
        const resp_mux = self.resp_mux;
        self.resp_mux = null;
        self.pending_condition.broadcast(self.io); // Wake up all waiters
        self.pending_mutex.unlock(self.io);

        if (resp_mux) |sub| {
            sub.deinit(); // This will unsubscribe and release the user reference
        }

        self.pending_mutex.lockUncancelable(self.io);
        defer self.pending_mutex.unlock(self.io);

        // Clean up any remaining pending responses
        if (self.pending_responses.count() > 0) {
            log.warn("Cleaning up {} remaining pending responses during shutdown", .{self.pending_responses.count()});
            var iterator = self.pending_responses.iterator();
            while (iterator.next()) |entry| {
                switch (entry.value_ptr.*) {
                    .single => |*result| {
                        if (result.msg) |msg| {
                            msg.deinit();
                        }
                        self.allocator.free(result.subject);
                    },
                    .multi => |*result| {
                        while (result.msgs.pop()) |msg| {
                            msg.deinit();
                        }
                    },
                }
            }
        }

        self.pending_responses.deinit(self.allocator);
    }

    /// Permanently reject new requests and wake requests already waiting for
    /// a response. Resource destruction remains in deinit(), since the
    /// response subscription may still have user-visible references.
    pub fn close(self: *ResponseManager) void {
        self.pending_mutex.lockUncancelable(self.io);
        defer self.pending_mutex.unlock(self.io);

        if (self.is_closed) return;
        self.is_closed = true;
        self.pending_condition.broadcast(self.io);
    }

    pub fn ensureInitialized(self: *ResponseManager, connection: *Connection) !void {
        try self.pending_mutex.lock(self.io);
        defer self.pending_mutex.unlock(self.io);

        if (self.is_closed) return error.ConnectionClosed;

        // Already initialized by another thread
        if (self.resp_mux != null) return;

        // Create an unique identifier for the response manager
        var nuid_buf: [nuid.NUID_TOTAL_LEN]u8 = undefined;
        nuid.next(&nuid_buf);
        // Connection.connect validates the prefix against inbox.max_prefix_len,
        // so the buffer fits; a ResponseManager built by hand with a longer one
        // is told, rather than panicking.
        self.resp_sub_prefix = std.fmt.bufPrint(&self.resp_sub_prefix_buf, "{s}.{s}.", .{ self.inbox_prefix, &nuid_buf }) catch return error.InvalidInboxPrefix;

        // Create wildcard subscription using a temporary buffer
        var subject_buf: [INBOX_PREFIX_LEN + 1]u8 = undefined;
        const subject = std.fmt.bufPrint(&subject_buf, "{s}*", .{self.resp_sub_prefix}) catch unreachable;

        // Subscribe to the wildcard subject
        self.resp_mux = try connection.subscribe(subject, responseHandlerWrapper, .{self});

        log.debug("Initialized response manager with prefix: {s}, wildcard: {s}", .{ self.resp_sub_prefix, subject });
    }

    pub fn createRequest(self: *ResponseManager, subject: []const u8) !RequestHandle {
        const owned = try self.allocator.dupe(u8, subject);
        errdefer self.allocator.free(owned);

        try self.pending_mutex.lock(self.io);
        defer self.pending_mutex.unlock(self.io);

        if (self.is_closed) return error.ConnectionClosed;

        const rid = self.rid_counter;
        self.rid_counter += 1;

        try self.pending_responses.put(self.allocator, rid, .{ .single = .{ .subject = owned } });

        return RequestHandle{ .rid = rid };
    }

    pub fn createMultiRequest(self: *ResponseManager) !RequestHandle {
        try self.pending_mutex.lock(self.io);
        defer self.pending_mutex.unlock(self.io);

        if (self.is_closed) return error.ConnectionClosed;

        const rid = self.rid_counter;
        self.rid_counter += 1;

        try self.pending_responses.put(self.allocator, rid, .{ .multi = .{} });

        return RequestHandle{ .rid = rid };
    }

    pub fn getReplySubject(self: *ResponseManager, allocator: std.mem.Allocator, handle: RequestHandle) ![]u8 {
        return try std.fmt.allocPrint(allocator, "{s}{d}", .{ self.resp_sub_prefix, handle.rid });
    }

    pub fn cleanupRequestInternal(self: *ResponseManager, entry: std.AutoHashMapUnmanaged(u64, ResponseResult).Entry) void {
        // If there's a pending message, clean it up
        switch (entry.value_ptr.*) {
            .single => |*result| {
                if (result.msg) |msg| {
                    msg.deinit();
                }
                self.allocator.free(result.subject);
            },
            .multi => |*result| {
                while (result.msgs.pop()) |msg| {
                    msg.deinit();
                }
            },
        }

        self.pending_responses.removeByPtr(entry.key_ptr);
        self.pending_condition.broadcast(self.io);
    }

    pub fn cleanupRequest(self: *ResponseManager, handle: RequestHandle) void {
        self.pending_mutex.lockUncancelable(self.io);
        defer self.pending_mutex.unlock(self.io);

        const entry = self.pending_responses.getEntry(handle.rid) orelse return;
        self.cleanupRequestInternal(entry);

        log.debug("Cleaned up request map entry with rid: {d}", .{handle.rid});
    }

    pub fn waitForResponse(self: *ResponseManager, handle: RequestHandle, timeout: Io.Timeout) !*Message {
        try self.pending_mutex.lock(self.io);
        defer self.pending_mutex.unlock(self.io);

        if (self.is_closed) return error.ConnectionClosed;

        const deadline = io_util.deadline(self.io, timeout);
        while (true) {
            // Look up entry fresh each iteration - previous pointers may be invalid after timedWait
            const entry = self.pending_responses.getEntry(handle.rid) orelse {
                return error.UnknownRequest;
            };

            var cleanup = false;
            defer if (cleanup) self.cleanupRequestInternal(entry);

            std.debug.assert(entry.value_ptr.* == .single);
            const result = &entry.value_ptr.single;

            if (result.msg) |msg| {
                cleanup = true;
                if (msg.isNoResponders()) {
                    return error.NoResponders;
                }
                result.msg = null; // Transfer ownership to caller
                return msg;
            }

            if (result.refused) {
                cleanup = true;
                return error.PermissionViolation;
            }

            if (self.is_closed) {
                cleanup = true;
                return error.ConnectionClosed;
            }

            if (io_util.expired(self.io, deadline)) {
                cleanup = true;
                return error.Timeout;
            }

            // After this call, any entry pointers become invalid due to potential HashMap modifications
            cleanup = false;
            self.pending_condition.waitTimeout(self.io, &self.pending_mutex, deadline) catch |err| switch (err) {
                error.Canceled => |e| return e,
                error.Timeout => {}, // Continue loop to check conditions
            };
        }
    }

    /// The server refused a publish to `subject`: every single-reply request waiting on that subject
    /// fails with `PermissionViolation` now, and only those. A refusal of any other message on the
    /// connection leaves them alone.
    /// nats.js correlates by subject too, but fails only the first match for each refusal. The server
    /// does not say which message it refused: were an earlier request on the subject accepted and a
    /// later one refused (grants changed in between), the first match would be the wrong one, and the
    /// refused one would wait out its timeout. Failing all of them can fail that accepted request early.
    /// shortcut: multi-reply requests (requestMany) still end at their timeout; none needs this yet.
    pub fn refuse(self: *ResponseManager, subject: []const u8) void {
        self.pending_mutex.lockUncancelable(self.io);
        defer self.pending_mutex.unlock(self.io);

        var refused = false;
        var it = self.pending_responses.valueIterator();
        while (it.next()) |value| switch (value.*) {
            .single => |*result| if (std.mem.eql(u8, result.subject, subject)) {
                result.refused = true;
                refused = true;
            },
            .multi => {},
        };
        if (refused) self.pending_condition.broadcast(self.io);
    }

    /// Options for controlling requestMany behavior (ADR-47 compliant)
    pub const WaitForMultiResponseOptions = struct {
        /// Maximum number of messages to collect before stopping
        max_messages: ?usize = null,

        /// Sentinel function: return true to continue processing, false to stop (ADR-47)
        /// This follows ADR-47 specification (differs from Go implementation)
        sentinelFn: ?*const fn (*Message) bool = null,

        /// Stall timeout: max time to wait between subsequent messages.
        /// After the first message, if no new messages arrive within this
        /// time, collection stops
        stall: ?Io.Timeout = null,
    };

    pub fn waitForMultiResponse(self: *ResponseManager, handle: RequestHandle, timeout: Io.Timeout, options: WaitForMultiResponseOptions) !MessageList {
        try self.pending_mutex.lock(self.io);
        defer self.pending_mutex.unlock(self.io);

        if (self.is_closed) return error.ConnectionClosed;

        var msgs: MessageList = .{};
        var done = false;

        errdefer {
            while (msgs.pop()) |msg| {
                msg.deinit();
            }
        }

        const deadline = io_util.deadline(self.io, timeout);
        while (true) {
            // Look up entry fresh each iteration - previous pointers may be invalid after timedWait
            const entry = self.pending_responses.getEntry(handle.rid) orelse {
                return error.UnknownRequest;
            };

            var cleanup = false;
            defer if (cleanup) self.cleanupRequestInternal(entry);

            std.debug.assert(entry.value_ptr.* == .multi);
            const result = &entry.value_ptr.multi;

            while (result.msgs.pop()) |msg| {
                if (msg.isNoResponders()) {
                    msg.deinit();
                    done = true;
                    break;
                }

                msgs.push(msg);

                if (options.max_messages) |max_messages| {
                    if (msgs.len >= max_messages) {
                        done = true;
                        break;
                    }
                }

                // ADR-47: Sentinel function returns true to continue, false to stop
                if (options.sentinelFn) |sentinelFn| {
                    if (msgs.tail) |last_msg| {
                        if (!sentinelFn(last_msg)) {
                            done = true;
                            break;
                        }
                    }
                }
            }

            if (done) {
                cleanup = true;
                if (msgs.len > 0) {
                    return msgs;
                }
                return error.NoResponders;
            }

            if (self.is_closed) {
                cleanup = true;
                if (msgs.len > 0) {
                    return msgs;
                }
                return error.ConnectionClosed;
            }

            if (io_util.expired(self.io, deadline)) {
                cleanup = true;
                if (msgs.len > 0) {
                    return msgs;
                }
                return error.Timeout;
            }

            // Calculate the wait deadline: use the stall timeout after the
            // first message, if configured
            var wait_deadline = deadline;
            if (msgs.len > 0) {
                if (options.stall) |stall| {
                    wait_deadline = io_util.earlierDeadline(deadline, io_util.deadline(self.io, stall));
                }
            }

            // After this call, any entry pointers become invalid due to potential HashMap modifications
            self.pending_condition.waitTimeout(self.io, &self.pending_mutex, wait_deadline) catch |err| switch (err) {
                error.Canceled => |e| {
                    // The operation's deadline task may cancel this same wait
                    // as its timeout expires. Preserve the existing partial-
                    // batch contract; an earlier external cancel still fails.
                    if (io_util.expired(self.io, deadline) and msgs.len > 0) return msgs;
                    return e;
                },
                error.Timeout => {
                    // Timeout or stall - return what we have collected so
                    // far. The map entry is left for the caller's
                    // cleanupRequest; `entry` may be stale at this point and
                    // must not be touched.
                    if (msgs.len > 0) {
                        return msgs;
                    }
                    return error.Timeout;
                },
            };
        }
    }

    fn responseHandlerWrapper(msg: *Message, manager: *ResponseManager) !void {
        // Regular subscribe handler wrapper
        try manager.responseHandler(msg);
    }

    fn responseHandler(self: *ResponseManager, msg: *Message) !void {
        var own_msg = true;
        defer if (own_msg) msg.deinit();

        const rid = self.extractRid(msg.subject) orelse {
            log.warn("Received response with invalid rid: {s}", .{msg.subject});
            return;
        };

        try self.pending_mutex.lock(self.io);
        defer self.pending_mutex.unlock(self.io);

        // Don't process responses after shutdown
        if (self.is_closed) return;

        const entry = self.pending_responses.getEntry(rid) orelse {
            log.warn("Received response for unknown rid: {d}", .{rid});
            return;
        };

        switch (entry.value_ptr.*) {
            .single => |*result| {
                if (result.msg != null) {
                    log.warn("Received multiple responses for rid: {d}", .{rid});
                    return;
                }
                result.msg = msg;
                own_msg = false; // Message ownership transferred to response
            },
            .multi => |*result| {
                result.msgs.push(msg);
                own_msg = false; // Message ownership transferred to response
            },
        }

        self.pending_condition.broadcast(self.io); // Wake up waiting fibers
    }

    fn extractRid(self: *ResponseManager, subject: []const u8) ?u64 {
        if (std.mem.startsWith(u8, subject, self.resp_sub_prefix)) {
            const rid_str = subject[self.resp_sub_prefix.len..];
            return std.fmt.parseInt(u64, rid_str, 10) catch null;
        }
        return null;
    }

    /// Get the wildcard subscription for registering with connection
    pub fn getSubscription(self: *ResponseManager) ?*Subscription {
        return self.resp_mux;
    }
};

test "response manager basic functionality" {
    const testing = std.testing;
    const allocator = testing.allocator;

    var manager = ResponseManager.init(allocator, std.testing.io, inbox.default_prefix);
    defer manager.deinit();

    // Test that we can create request handles with different rids
    const handle1 = try manager.createRequest("test.subject");
    defer manager.cleanupRequest(handle1);

    const handle2 = try manager.createRequest("test.subject");
    defer manager.cleanupRequest(handle2);

    try testing.expect(handle1.rid != handle2.rid);
    try testing.expectEqual(@as(u64, 0), handle1.rid);
    try testing.expectEqual(@as(u64, 1), handle2.rid);
}

test "request handle timeout functionality" {
    const testing = std.testing;
    const allocator = testing.allocator;

    var manager = ResponseManager.init(allocator, std.testing.io, inbox.default_prefix);
    defer manager.deinit();

    const handle = try manager.createRequest("test.subject");
    defer manager.cleanupRequest(handle);

    // Test timeout behavior
    const start = io_util.now(std.testing.io);
    const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(1), .clock = .awake } };
    const result = manager.waitForResponse(handle, timeout);
    const duration = start.durationTo(io_util.now(std.testing.io)).nanoseconds;

    try testing.expectError(error.Timeout, result);
    try testing.expect(duration >= 1_000_000); // At least 1ms passed
}

test "multi-response request creation and timeout" {
    const testing = std.testing;
    const allocator = testing.allocator;

    var manager = ResponseManager.init(allocator, std.testing.io, inbox.default_prefix);
    defer manager.deinit();

    // Test that we can create multi-response request handles
    const handle = try manager.createMultiRequest();
    defer manager.cleanupRequest(handle);

    // Test timeout behavior for multi-response
    const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(1), .clock = .awake } };
    const result = manager.waitForMultiResponse(handle, timeout, .{});
    try testing.expectError(error.Timeout, result);
}

test "multi-response returns collected messages when manager closes" {
    const testing = std.testing;
    const CloseAfterFirst = struct {
        var collected: xsync.Event = .init;

        fn keepCollecting(_: *Message) bool {
            collected.set(std.testing.io);
            return true;
        }

        fn close(manager: *ResponseManager) void {
            collected.wait(std.testing.io) catch return;
            manager.close();
        }
    };

    const io = std.testing.io;
    var manager = ResponseManager.init(std.testing.allocator, io, inbox.default_prefix);
    defer manager.deinit();

    const handle = try manager.createMultiRequest();
    defer manager.cleanupRequest(handle);

    var msg = Message.init(std.testing.allocator);
    msg.subject = "0";
    msg.data = "partial";
    try manager.responseHandler(&msg);

    var closer = try io.concurrent(CloseAfterFirst.close, .{&manager});
    defer closer.cancel(io);

    var messages = try manager.waitForMultiResponse(handle, .none, .{ .sentinelFn = CloseAfterFirst.keepCollecting });
    closer.await(io);
    defer while (messages.pop()) |returned| returned.deinit();

    try testing.expectEqual(@as(usize, 1), messages.len);
    try testing.expectEqualStrings("partial", messages.head.?.data);
}

test "a refusal fails the requests on its subject only, at once" {
    var manager = ResponseManager.init(std.testing.allocator, std.testing.io, inbox.default_prefix);
    defer manager.deinit();

    const direct = try manager.createRequest("$JS.API.DIRECT.GET.S");
    defer manager.cleanupRequest(direct);
    const other = try manager.createRequest("$JS.API.STREAM.INFO.S");
    defer manager.cleanupRequest(other);

    // A refusal of a message that is not a request (an ack, a publish) touches neither.
    manager.refuse("zb.denied");
    try std.testing.expectError(error.Timeout, manager.waitForResponse(direct, .{ .duration = .{ .raw = .fromMilliseconds(10), .clock = .awake } }));

    const again = try manager.createRequest("$JS.API.DIRECT.GET.S");
    manager.refuse("$JS.API.DIRECT.GET.S");
    // Bounded, so a regression fails instead of hanging; refused, it returns before the bound.
    try std.testing.expectError(error.PermissionViolation, manager.waitForResponse(again, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } }));
    try std.testing.expectError(error.Timeout, manager.waitForResponse(other, .{ .duration = .{ .raw = .fromMilliseconds(10), .clock = .awake } }));
}

test "a refusal wakes the requests already blocked on its subject" {
    const Waiter = struct {
        const Outcome = struct { err: ?anyerror, elapsed_ms: i64 };

        fn run(manager: *ResponseManager, handle: RequestHandle) Outcome {
            const io = std.testing.io;
            const start = io_util.now(io);
            const result = manager.waitForResponse(handle, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
            const elapsed: i64 = @intCast(@divTrunc(start.durationTo(io_util.now(io)).nanoseconds, std.time.ns_per_ms));
            const msg = result catch |err| return .{ .err = err, .elapsed_ms = elapsed };
            msg.deinit();
            return .{ .err = null, .elapsed_ms = elapsed };
        }
    };

    const io = std.testing.io;
    var manager = ResponseManager.init(std.testing.allocator, io, inbox.default_prefix);
    defer manager.deinit();

    const first = try manager.createRequest("$JS.API.DIRECT.GET.S");
    defer manager.cleanupRequest(first);
    const second = try manager.createRequest("$JS.API.DIRECT.GET.S");
    defer manager.cleanupRequest(second);

    var first_wait = try io.concurrent(Waiter.run, .{ &manager, first });
    defer _ = first_wait.cancel(io);
    var second_wait = try io.concurrent(Waiter.run, .{ &manager, second });
    defer _ = second_wait.cancel(io);

    // A waiter registers with the condition while it holds pending_mutex and releases it only to
    // park, so once both are counted, refuse() can only run with both blocked.
    var polls: usize = 0;
    while (manager.pending_condition.state.load(.acquire).waiters < 2) : (polls += 1) {
        if (polls == 2000) return error.WaitersNeverBlocked;
        try io.sleep(.fromMilliseconds(1), .awake);
    }

    // One refusal, both requests: every request on the subject fails, not only the first.
    manager.refuse("$JS.API.DIRECT.GET.S");
    for ([_]Waiter.Outcome{ first_wait.await(io), second_wait.await(io) }) |outcome| {
        try std.testing.expectEqual(@as(?anyerror, error.PermissionViolation), outcome.err);
        // A lost wakeup still returns this error, but only at the 5 s deadline: the time is the check.
        try std.testing.expect(outcome.elapsed_ms < 3000);
    }
}
