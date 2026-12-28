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
const AtomicU64 = @import("atomic_u64.zig").AtomicU64;
const xsync = @import("xsync");
const Io = std.Io;
const io_util = @import("io_util.zig");
const Allocator = std.mem.Allocator;
const Message = @import("message.zig").Message;
const RefCounter = @import("ref_counter.zig").RefCounter;
const ConcurrentQueue = @import("queue.zig").ConcurrentQueue;
const Connection = @import("connection.zig").Connection;

const log = @import("log.zig").log;

// Message handler storage for type-erased callback
// Error set for message handlers

pub const MsgHandler = struct {
    ptr: *anyopaque,
    callFn: *const fn (ptr: *anyopaque, msg: *Message) anyerror!void,
    cleanupFn: *const fn (ptr: *anyopaque, allocator: Allocator) void,

    pub fn call(self: *const MsgHandler, msg: *Message) anyerror!void {
        return self.callFn(self.ptr, msg);
    }

    pub fn cleanup(self: *const MsgHandler, allocator: Allocator) void {
        self.cleanupFn(self.ptr, allocator);
    }
};

pub const Subscription = struct {
    nc: *Connection,
    sid: u64,
    subject: []const u8,
    queue: ?[]const u8 = null,
    messages: MessageQueue,

    // Reference counting for safe cleanup
    ref_counter: RefCounter(u32) = RefCounter(u32).init(),

    // Callback support
    handler: ?MsgHandler = null,

    // Handler task group (for async subscriptions only)
    handler_group: Io.Group = .init,

    // Track pending messages and bytes for both sync and async subscriptions
    pending_msgs: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    pending_bytes: AtomicU64 = AtomicU64.init(0),

    // Slow-consumer protection: when either pending limit is exceeded,
    // incoming messages for this subscription are dropped and counted
    // (0 = unlimited). Defaults match nats.go.
    pending_msgs_limit: std.atomic.Value(u32) = std.atomic.Value(u32).init(default_pending_msgs_limit),
    /// Another subscription whose reader is woken (its wait ends as a timeout would)
    /// whenever a message arrives here: one thread can wait on one subscription and
    /// still be told at once that this one has something. Set before messages flow;
    /// the peer must outlive this subscription.
    wake_on_message: ?*Subscription = null,
    pending_bytes_limit: AtomicU64 = AtomicU64.init(default_pending_bytes_limit),
    dropped_msgs: AtomicU64 = AtomicU64.init(0),
    slow_consumer: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    // Armed when a synchronous subscription enters a slow-consumer episode;
    // consumed by the next synchronous receive. Multiple episodes before a
    // receive coalesce into one report; dropped_msgs provides the exact count.
    sc_error_pending: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    // Autounsubscribe state
    max_msgs: AtomicU64 = AtomicU64.init(0), // 0 means no limit
    delivered_msgs: AtomicU64 = AtomicU64.init(0),

    // Drain state
    draining: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    // Independent of pending_msgs, so the barrier neither consumes capacity
    // nor changes the public message counters. The PING id is guarded by
    // Connection.mutex and invalidated before a new socket resets its counters.
    drain_barrier_pending: std.atomic.Value(bool) = .init(false),
    drain_ping_id: u64 = 0,
    connection_drain_counted: std.atomic.Value(bool) = .init(false),
    drain_complete: xsync.Event = .init,
    drain_succeeded: std.atomic.Value(bool) = .init(false),
    connection_closed: std.atomic.Value(bool) = .init(false),

    pub const MessageQueue = ConcurrentQueue(*Message, 1024); // 1K chunk size

    // Default pending limits, matching nats.go.
    pub const default_pending_msgs_limit: u32 = 500_000;
    pub const default_pending_bytes_limit: u64 = 64 * 1024 * 1024;

    /// Create a subscription. Takes ownership of `handler` on both success and
    /// failure: on success `destroy` cleans it up, on failure this function
    /// does. Callers must not register their own cleanup for it, or it would
    /// be freed twice.
    pub fn create(nc: *Connection, sid: u64, subject: []const u8, queue_group: ?[]const u8, handler: ?MsgHandler) !*Subscription {
        errdefer if (handler) |h| h.cleanup(nc.allocator);

        const sub = try nc.allocator.create(Subscription);
        errdefer nc.allocator.destroy(sub);

        const subject_copy = try nc.allocator.dupe(u8, subject);
        errdefer nc.allocator.free(subject_copy);

        const queue_group_copy = if (queue_group) |group| try nc.allocator.dupe(u8, group) else null;
        errdefer if (queue_group_copy) |group| nc.allocator.free(group);

        sub.* = Subscription{
            .nc = nc,
            .sid = sid,
            .subject = subject_copy,
            .queue = queue_group_copy,
            .messages = MessageQueue.init(nc.allocator, nc.io, .{}),
            .handler = handler,
        };

        // Starts with the single reference from RefCounter.init(), owned by
        // the caller. The connection takes its own reference only once
        // registerSubscription has fully succeeded, so every failure between
        // here and there unwinds through the caller's `errdefer sub.release()`
        // and destroys the subscription.
        _ = nc.live_subscriptions.fetchAdd(1, .monotonic);

        return sub;
    }

    /// Start the handler fiber for async subscriptions.
    /// This should be called after the subscription is fully registered.
    pub fn startHandler(self: *Subscription) !void {
        if (self.handler == null) return; // Sync subscription, no handler fiber needed

        try self.handler_group.concurrent(self.nc.io, handlerLoop, .{self});
    }

    /// Handler fiber loop - waits for messages and calls the handler
    fn handlerLoop(self: *Subscription) void {
        log.debug("Handler fiber started for subscription {}", .{self.sid});

        while (true) {
            // Park until a message arrives. No periodic ticking is needed:
            // destroy() closes the queue before joining this task (waking
            // the wait with Closed), and cancelation interrupts it.
            const msg = self.messages.pop(.none) catch |err| switch (err) {
                error.Closed, error.Canceled => {
                    log.debug("Subscription {} queue closed, stopping handler", .{self.sid});
                    break;
                },
                error.Timeout => unreachable, // .none never times out
            };

            // Check autounsubscribe limit
            const max = self.max_msgs.load(.acquire);
            const delivered = self.delivered_msgs.fetchAdd(1, .acq_rel) + 1;

            // Save message data length before handler is called
            const message_data_len = msg.data.len;

            // Call the handler
            var canceled = false;
            if (self.handler) |handler| {
                handler.call(msg) catch |err| {
                    if (err == error.Canceled) {
                        canceled = true;
                    } else {
                        log.err("Message handler failed for subscription {}: {}", .{ self.sid, err });
                    }
                };
            } else {
                // No handler - shouldn't happen for async subscriptions
                log.warn("Received message for subscription {} without handler", .{self.sid});
                msg.deinit();
            }

            // Decrement pending counters after handler completes
            decrementPending(self, message_data_len);

            if (canceled) {
                log.debug("Handler fiber for subscription {} canceled, stopping", .{self.sid});
                break;
            }

            // Check if we've reached autounsubscribe limit
            if (max > 0 and delivered >= max) {
                log.debug("Subscription {} reached autounsubscribe limit ({}), removing", .{ self.sid, max });
                self.nc.removeSubscriptionInternal(self.sid);
                break;
            }
        }

        log.debug("Handler fiber stopped for subscription {}", .{self.sid});
    }

    /// Unsubscribe from the server and release the user reference.
    /// After calling this, the subscription should not be used.
    ///
    /// Do not call from the subscription's own message handler: this joins
    /// that handler's task, and a task cannot wait for itself.
    pub fn deinit(self: *Subscription) void {
        // Join the handler while the caller's reference still keeps the
        // subscription alive: a handler that reaches its autounsubscribe
        // limit drops the connection's reference itself, and must never be
        // the one dropping the last reference, since destroy() joins it.
        self.closeFromConnection();
        self.handler_group.cancel(self.nc.io);

        self.nc.unsubscribe(self);
        self.release(); // Release user reference
    }

    fn destroy(self: *Subscription) void {
        // Close the queue before canceling the handler task group: cancelation
        // is delivered only once, and a user callback may swallow it (e.g. an
        // `io.sleep(...) catch {}`), in which case the handler loop keeps
        // polling the queue and only a `Closed` result makes it exit.
        self.messages.close();

        // Cancel handler task group and wait for completion
        self.handler_group.cancel(self.nc.io);

        self.nc.allocator.free(self.subject);

        if (self.queue) |queue_group| {
            self.nc.allocator.free(queue_group);
        }

        // Clean up handler context if present
        if (self.handler) |handler| {
            handler.cleanup(self.nc.allocator);
        }

        // Clean up messages still pending in the closed queue
        while (self.messages.tryPop()) |msg| {
            msg.deinit();
        }
        self.messages.deinit();

        const nc = self.nc;
        nc.allocator.destroy(self);
        _ = nc.live_subscriptions.fetchSub(1, .release);
    }

    /// Wake subscription receivers and drain waiters when their owning
    /// connection becomes terminal. The subscription object remains valid
    /// until its normal reference-counted destruction.
    pub fn closeFromConnection(self: *Subscription) void {
        self.connection_closed.store(true, .release);
        self.messages.close();
        self.drain_complete.set(self.nc.io);
        if (self.connection_drain_counted.load(.seq_cst) and !self.drain_succeeded.load(.seq_cst)) {
            // Explicit teardown or socket loss is not a successful drain.
            // This can run under subs_mutex, so only wake the connection's
            // waiter here; never take Connection.mutex or start a flush.
            self.nc.drain_completion.set(self.nc.io);
        }
        self.finishDrainBarrier();
    }

    /// Set the pending limits for this subscription (0 = unlimited).
    /// Messages arriving while a limit is exceeded are dropped and counted
    /// in `dropped()`, and the connection's `slow_consumer_cb` is notified
    /// once per slow-consumer episode.
    pub fn setPendingLimits(self: *Subscription, msgs_limit: u32, bytes_limit: u64) void {
        self.pending_msgs_limit.store(msgs_limit, .release);
        self.pending_bytes_limit.store(bytes_limit, .release);
    }

    /// Number of messages dropped for this subscription because a pending
    /// limit was exceeded.
    pub fn dropped(self: *const Subscription) u64 {
        return self.dropped_msgs.load(.acquire);
    }

    pub fn retain(self: *Subscription) void {
        self.ref_counter.incr();
    }

    pub fn release(self: *Subscription) void {
        if (self.ref_counter.decr()) {
            // Last reference - actually free the subscription
            self.destroy();
        }
    }

    /// Begin an asynchronous drain. Completion requires the server's PONG
    /// after UNSUB as well as an empty local queue and finished callbacks.
    pub fn drain(self: *Subscription) void {
        self.nc.drainSubscriptionInternal(self) catch |err| {
            self.closeFromConnection();
            // A failed subscription barrier invalidates connection drain too.
            if (self.nc.isDraining()) self.nc.close();
            if (err == error.Canceled) self.nc.io.recancel();
        };
    }

    pub fn finishDrainBarrier(self: *Subscription) void {
        if (self.drain_barrier_pending.swap(false, .acq_rel)) self.maybeCompleteDrain();
    }

    fn maybeCompleteDrain(self: *Subscription) void {
        if (!self.isDraining() or self.connection_closed.load(.acquire) or
            self.drain_barrier_pending.load(.acquire) or self.pending_msgs.load(.acquire) != 0) return;
        if (self.drain_succeeded.cmpxchgStrong(false, true, .seq_cst, .seq_cst) != null) return;
        self.messages.close();
        self.drain_complete.set(self.nc.io);
        self.notifyConnectionDrain();
    }

    pub fn notifyConnectionDrain(self: *Subscription) void {
        if (self.connection_drain_counted.swap(false, .seq_cst)) self.nc.notifySubscriptionDrainComplete();
    }

    pub fn isDraining(self: *Subscription) bool {
        return self.draining.load(.acquire);
    }

    pub fn isDrainComplete(self: *Subscription) bool {
        return self.draining.load(.acquire) and self.drain_succeeded.load(.acquire);
    }

    /// Wait for the subscription drain to finish.
    pub fn waitForDrainCompletion(self: *Subscription, timeout: Io.Timeout) !void {
        if (self.drain_succeeded.load(.acquire)) return;
        if (self.connection_closed.load(.acquire)) return error.ConnectionClosed;
        if (!self.draining.load(.acquire)) {
            return error.NotDraining;
        }

        if (timeout == .none) {
            try self.drain_complete.wait(self.nc.io);
        } else {
            try self.drain_complete.waitTimeout(self.nc.io, timeout);
        }

        if (!self.drain_succeeded.load(.acquire)) {
            return error.ConnectionClosed;
        }
    }

    pub const AutoUnsubscribeError = error{
        MaxAlreadyReached,
        InvalidMax,
        SubscriptionClosed,
        SendFailed,
    };

    /// Issues an automatic unsubscribe that is processed by the server when 'max' messages have been received.
    /// This can be useful when sending a request to an unknown number of subscribers.
    pub fn autoUnsubscribe(self: *Subscription, max: u64) (Io.Cancelable || AutoUnsubscribeError)!void {
        if (max == 0) return AutoUnsubscribeError.InvalidMax;

        const current_delivered = self.delivered_msgs.load(.acquire);
        if (current_delivered >= max) {
            return AutoUnsubscribeError.MaxAlreadyReached;
        }

        // Send protocol message to server first
        self.nc.unsubscribeInternal(self.sid, max) catch |err| {
            if (err == error.Canceled) return error.Canceled;
            return AutoUnsubscribeError.SendFailed;
        };

        // Only set the limit after successfully sending UNSUB
        self.max_msgs.store(max, .release);
    }

    pub const ReceiveError = Io.Cancelable || error{
        ConnectionClosed,
        /// One or more messages were dropped for this subscription because a
        /// pending limit was exceeded. Reports the start of a slow-consumer
        /// episode; multiple episodes may coalesce if the error is not
        /// consumed between them. See `dropped()` for exact loss accounting.
        SlowConsumer,
    };

    pub const ReceiveTimeoutError = ReceiveError || Io.Timeout.Error;

    /// Wait indefinitely for the next message.
    pub fn nextMsg(self: *Subscription) ReceiveError!*Message {
        return self.nextMsgInternal(.none) catch |err| switch (err) {
            error.Timeout => unreachable,
            else => |other| return other,
        };
    }

    /// Wait up to `timeout` for the next message.
    /// Returns `error.ConnectionClosed` once the queue is closed and drained.
    pub fn nextMsgTimeout(self: *Subscription, timeout: Io.Timeout) ReceiveTimeoutError!*Message {
        return self.nextMsgInternal(timeout);
    }

    fn nextMsgInternal(self: *Subscription, timeout: Io.Timeout) ReceiveTimeoutError!*Message {
        // Report dropped messages in-band so synchronous consumers learn
        // about the loss even without a slow_consumer_cb.
        if (self.sc_error_pending.swap(false, .acq_rel)) {
            return error.SlowConsumer;
        }

        // Check if subscription has reached autounsubscribe limit
        const max = self.max_msgs.load(.acquire);
        if (max > 0 and self.delivered_msgs.load(.acquire) >= max) {
            return switch (timeout) {
                .none => error.ConnectionClosed,
                .duration, .deadline => error.Timeout,
            };
        }

        const msg = self.messages.pop(timeout) catch |err| switch (err) {
            error.Timeout => return error.Timeout,
            error.Closed => return error.ConnectionClosed,
            error.Canceled => return error.Canceled,
        };

        self.messageConsumed(msg);
        return msg;
    }

    /// Return the next immediately available message, or null.
    /// This operation does not block and is not a cancelation point.
    pub fn tryNextMsg(self: *Subscription) ?*Message {
        if (self.reachedAutoUnsubscribeLimit()) return null;

        const msg = self.messages.tryPop() orelse return null;
        self.messageConsumed(msg);
        return msg;
    }

    /// Wait indefinitely for at least one message, then drain up to
    /// `output.len` currently available messages into `output`.
    pub fn nextMsgBatch(self: *Subscription, output: []*Message) ReceiveError!usize {
        if (output.len == 0) return 0;

        output[0] = try self.nextMsg();
        return self.drainBatch(output, 1);
    }

    /// Wait up to `timeout` for at least one message, then drain up to
    /// `output.len` currently available messages into `output`.
    pub fn nextMsgBatchTimeout(self: *Subscription, output: []*Message, timeout: Io.Timeout) ReceiveTimeoutError!usize {
        if (output.len == 0) return 0;

        output[0] = try self.nextMsgTimeout(timeout);
        return self.drainBatch(output, 1);
    }

    fn drainBatch(self: *Subscription, output: []*Message, start: usize) usize {
        var count = start;
        while (count < output.len) : (count += 1) {
            output[count] = self.tryNextMsg() orelse break;
        }

        return count;
    }

    /// Drain up to `output.len` immediately available messages into `output`.
    /// Returns zero when no messages are available.
    pub fn tryNextMsgBatch(self: *Subscription, output: []*Message) usize {
        var count: usize = 0;
        while (count < output.len) : (count += 1) {
            output[count] = self.tryNextMsg() orelse break;
        }
        return count;
    }

    fn reachedAutoUnsubscribeLimit(self: *Subscription) bool {
        const max = self.max_msgs.load(.acquire);
        return max > 0 and self.delivered_msgs.load(.acquire) >= max;
    }

    fn messageConsumed(self: *Subscription, msg: *Message) void {
        // Increment delivered counter with proper memory ordering
        const delivered = self.delivered_msgs.fetchAdd(1, .acq_rel) + 1;

        // Decrement pending counters when message is consumed
        decrementPending(self, msg.data.len);

        // Check if we've reached the autounsubscribe limit
        const max_limit = self.max_msgs.load(.acquire);
        if (max_limit > 0 and delivered >= max_limit) {
            // Remove subscription from connection
            self.nc.removeSubscriptionInternal(self.sid);
        }
    }
};

// Helper function to create type-erased handlers
pub fn createMsgHandler(allocator: Allocator, comptime handlerFn: anytype, args: anytype) !MsgHandler {
    // Create a context struct to hold the function and arguments
    const Context = struct {
        args: @TypeOf(args),

        pub fn call(ctx: *anyopaque, msg: *Message) anyerror!void {
            const self_ctx: *@This() = @ptrCast(@alignCast(ctx));

            // Handle both fallible and non-fallible user handler functions
            const ReturnType = @typeInfo(@TypeOf(handlerFn)).@"fn".return_type.?;
            if (ReturnType == void) {
                // Non-fallible handler - just call it
                @call(.auto, handlerFn, .{msg} ++ self_ctx.args);
            } else {
                // Fallible handler - propagate error directly
                try @call(.auto, handlerFn, .{msg} ++ self_ctx.args);
            }
        }

        pub fn cleanup(ctx: *anyopaque, alloc: Allocator) void {
            const self_ctx: *@This() = @ptrCast(@alignCast(ctx));
            alloc.destroy(self_ctx);
        }
    };

    // Allocate context on heap
    const context = try allocator.create(Context);
    context.* = .{ .args = args };

    return MsgHandler{
        .ptr = context,
        .callFn = Context.call,
        .cleanupFn = Context.cleanup,
    };
}

// Internal functions for pending counter management (not part of public API)
pub fn incrementPending(sub: *Subscription, msg_size: usize) void {
    _ = sub.pending_msgs.fetchAdd(1, .acq_rel);
    _ = sub.pending_bytes.fetchAdd(msg_size, .acq_rel);
}

pub fn decrementPending(sub: *Subscription, msg_size: usize) void {
    const remaining_msgs = sub.pending_msgs.fetchSub(1, .acq_rel);
    _ = sub.pending_bytes.fetchSub(msg_size, .acq_rel);

    // The server barrier and the final local delivery can finish in either
    // order. Both paths check completion, and only one reports success.
    if (remaining_msgs == 1) sub.maybeCompleteDrain();
}
