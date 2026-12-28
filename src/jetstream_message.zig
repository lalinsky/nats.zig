const std = @import("std");
const Io = std.Io;
const Message = @import("message.zig").Message;
const Connection = @import("connection.zig").Connection;

pub const AckError = error{
    AlreadyAcked,
};

/// ACK response types for JetStream messages
const AckType = enum(u8) {
    ack, // +ACK - successful processing
    nak, // -NAK - negative ack, request redelivery
    term, // +TERM - terminate delivery, don't redeliver
    progress, // +WPI - work in progress, extend ack wait

    pub fn isFinal(self: AckType) bool {
        return self != .progress;
    }

    pub fn toString(self: AckType) []const u8 {
        return switch (self) {
            .ack => "+ACK",
            .nak => "-NAK",
            .term => "+TERM",
            .progress => "+WPI",
        };
    }
};

/// Consumer and stream sequence pair (matches Go NATS library SequencePair)
pub const SequencePair = struct {
    consumer: u64 = 0, // Consumer sequence number
    stream: u64 = 0, // Stream sequence number
};

/// JetStream message metadata (matches Go NATS library MsgMetadata)
pub const MsgMetadata = struct {
    sequence: SequencePair = .{}, // Consumer and stream sequence numbers
    num_delivered: u64 = 0, // Number of times this message has been delivered
    num_pending: u64 = 0, // Number of pending messages for this consumer
    timestamp: Io.Timestamp = .zero, // Message timestamp (wall clock) from reply subject
    stream: []const u8 = "", // Stream name
    consumer: []const u8 = "", // Consumer name
    domain: []const u8 = "", // JetStream domain (for clustered JetStream)
};

pub const JetStreamMessage = struct {
    /// Underlying NATS message
    msg: *Message,
    /// Connection for sending acknowledgments
    nc: *Connection,
    /// JetStream metadata (parsed from the reply subject)
    metadata: MsgMetadata = .{},
    /// Local final-ack admission guard for ACK/NAK/TERM, not a server receipt.
    /// Reserved before publishing; immediate admission failure restores false.
    acked: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// Who frees the message. A push subscription's handler owns it and may `deinit` it, but
    /// the subscription still auto-acks it after the handler returns: while the handler runs,
    /// `deinit` only records the request and the subscription frees it after the ack
    /// (`endHandler`). Freed first, the ack read a released message: freed memory, or a pooled
    /// message already reused by the next delivery, acked in its place.
    lifetime: std.atomic.Value(Lifetime) = .init(.owned),

    pub const Lifetime = enum(u8) { owned, in_handler, free_requested };

    pub fn deinit(self: *JetStreamMessage) void {
        if (self.lifetime.cmpxchgStrong(.in_handler, .free_requested, .acq_rel, .acquire) == null) return;
        self.msg.deinit();
    }

    /// The push subscription's side, once the handler and the auto-ack are done: frees the
    /// message if the handler asked to, otherwise hands it to the handler's owner, whose
    /// later `deinit` frees it at once. Nothing may touch `self` after this.
    pub fn endHandler(self: *JetStreamMessage) void {
        if (self.lifetime.cmpxchgStrong(.in_handler, .owned, .acq_rel, .acquire) == null) return;
        self.msg.deinit();
    }

    /// Queue an acknowledgement of successful processing. Success means local
    /// publish admission, not server receipt, fsync or an application commit.
    /// Lost ACKs can cause redelivery; application processing must be replay-safe.
    /// With no reply subject this retains the existing no-op behavior.
    pub fn ack(self: *JetStreamMessage) !void {
        try self.sendAck(.ack, null);
    }

    /// Negative acknowledge - request redelivery
    pub fn nak(self: *JetStreamMessage) !void {
        try self.sendAck(.nak, null);
    }

    /// Negative acknowledge with delay - request redelivery after `delay`.
    pub fn nakWithDelay(self: *JetStreamMessage, delay: Io.Duration) !void {
        try self.sendAck(.nak, delay);
    }

    /// Terminate delivery - don't redeliver this message
    pub fn term(self: *JetStreamMessage) !void {
        try self.sendAck(.term, null);
    }

    /// Indicate work in progress - extend ack wait timer
    /// Note: inProgress can be called multiple times per NATS specification
    pub fn inProgress(self: *JetStreamMessage) !void {
        try self.sendAck(.progress, null);
    }

    /// Read the local final-ack guard, shared by ACK, NAK and TERM.
    /// It can be true while admission is in progress; failure rolls it back.
    /// It is not proof of broker receipt, persistence or successful processing.
    pub fn isAcked(self: *JetStreamMessage) bool {
        return self.acked.load(.acquire);
    }

    /// Send acknowledgment to JetStream
    fn sendAck(self: *JetStreamMessage, ack_type: AckType, delay: ?Io.Duration) !void {
        if (self.msg.reply) |reply_subject| {
            if (ack_type.isFinal()) {
                // Check if already acknowledged using atomic compare-and-swap
                const was_acked = self.acked.cmpxchgStrong(false, true, .acq_rel, .acquire);
                if (was_acked != null) {
                    return AckError.AlreadyAcked;
                }
            }

            // If publish fails, revert the acknowledged flag to allow retry
            errdefer if (ack_type.isFinal()) self.acked.store(false, .release);

            // Format the acknowledgment message with optional delay
            var ack_message: [256]u8 = undefined;
            const ack_body = if (delay) |d| blk: {
                if (d.nanoseconds > 0) {
                    // The protocol message carries the delay in nanoseconds
                    const formatted = try std.fmt.bufPrint(&ack_message, "{s} {{\"delay\": {d}}}", .{ ack_type.toString(), d.toNanoseconds() });
                    break :blk formatted;
                } else {
                    break :blk ack_type.toString();
                }
            } else ack_type.toString();

            // Send the acknowledgment message
            try self.nc.publish(reply_subject, ack_body);
        }
    }
};

/// Parse v1 ACK subject format: $JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<tm>.<pending>
fn parseAckV1(subject: []const u8, metadata: *MsgMetadata) !void {
    var iter = std.mem.splitScalar(u8, subject, '.');
    var index: u8 = 0;

    while (iter.next()) |token| {
        switch (index) {
            0 => if (!std.mem.eql(u8, token, "$JS")) return error.InvalidSubject,
            1 => if (!std.mem.eql(u8, token, "ACK")) return error.InvalidSubject,
            2 => metadata.stream = token,
            3 => metadata.consumer = token,
            4 => metadata.num_delivered = try std.fmt.parseInt(u64, token, 10),
            5 => metadata.sequence.stream = try std.fmt.parseInt(u64, token, 10),
            6 => metadata.sequence.consumer = try std.fmt.parseInt(u64, token, 10),
            7 => metadata.timestamp = .{ .nanoseconds = try std.fmt.parseInt(u64, token, 10) },
            8 => metadata.num_pending = try std.fmt.parseInt(u64, token, 10),
            else => break,
        }
        index += 1;
    }
}

/// Parse v2 ACK subject format: $JS.ACK.<domain>.<account hash>.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<tm>.<pending>.<token>
fn parseAckV2(subject: []const u8, metadata: *MsgMetadata) !void {
    var iter = std.mem.splitScalar(u8, subject, '.');
    var index: u8 = 0;

    while (iter.next()) |token| {
        switch (index) {
            0 => if (!std.mem.eql(u8, token, "$JS")) return error.InvalidSubject,
            1 => if (!std.mem.eql(u8, token, "ACK")) return error.InvalidSubject,
            2 => {
                if (token.len > 0 and !std.mem.eql(u8, token, "_")) {
                    metadata.domain = token;
                }
            },
            3 => {}, // Skip account hash
            4 => metadata.stream = token,
            5 => metadata.consumer = token,
            6 => metadata.num_delivered = try std.fmt.parseInt(u64, token, 10),
            7 => metadata.sequence.stream = try std.fmt.parseInt(u64, token, 10),
            8 => metadata.sequence.consumer = try std.fmt.parseInt(u64, token, 10),
            9 => metadata.timestamp = .{ .nanoseconds = try std.fmt.parseInt(u64, token, 10) },
            10 => metadata.num_pending = try std.fmt.parseInt(u64, token, 10),
            11 => {}, // Skip token
            else => break,
        }
        index += 1;
    }
}

/// Parse ACK subject and populate metadata
pub fn parseAckSubject(subject: []const u8, metadata: *MsgMetadata) !void {
    const token_count = std.mem.count(u8, subject, ".") + 1;

    if (token_count == 9) {
        try parseAckV1(subject, metadata);
    } else if (token_count == 12) {
        try parseAckV2(subject, metadata);
    } else {
        return error.InvalidSubject;
    }
}

test "parseAckSubject invalid" {
    var m: MsgMetadata = .{};
    try std.testing.expectError(error.InvalidSubject, parseAckSubject("", &m));
    try std.testing.expectError(error.InvalidSubject, parseAckSubject("foo", &m));
    try std.testing.expectError(error.InvalidCharacter, parseAckSubject("$JS.ACK.STREAM.CONSUMER.a.b.c.d.e", &m));
    try std.testing.expectError(error.InvalidCharacter, parseAckSubject("$JS.ACK.DOMAIN.ACCOUNT_HASH.STREAM.CONSUMER.a.c.d.e.f.TOKEN", &m));
}

test "parseAckSubject v1" {
    // $JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<tm>.<pending>
    const subject = "$JS.ACK.STREAM.CONSUMER.123.456.789.10.11";
    var meta: MsgMetadata = .{};
    try parseAckSubject(subject, &meta);

    try std.testing.expectEqualStrings("", meta.domain);
    try std.testing.expectEqualStrings("STREAM", meta.stream);
    try std.testing.expectEqualStrings("CONSUMER", meta.consumer);
    try std.testing.expectEqual(123, meta.num_delivered);
    try std.testing.expectEqual(456, meta.sequence.stream);
    try std.testing.expectEqual(789, meta.sequence.consumer);
    try std.testing.expectEqual(10, meta.timestamp.nanoseconds);
    try std.testing.expectEqual(11, meta.num_pending);
}

test "parseAckSubject v2" {
    // $JS.ACK.<domain>.<account hash>.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<tm>.<pending>.<token>
    const subject = "$JS.ACK.DOMAIN.ACCOUNT_HASH.STREAM.CONSUMER.123.456.789.10.11.TOKEN";
    var meta: MsgMetadata = .{};
    try parseAckSubject(subject, &meta);

    try std.testing.expectEqualStrings("DOMAIN", meta.domain);
    try std.testing.expectEqualStrings("STREAM", meta.stream);
    try std.testing.expectEqualStrings("CONSUMER", meta.consumer);
    try std.testing.expectEqual(123, meta.num_delivered);
    try std.testing.expectEqual(456, meta.sequence.stream);
    try std.testing.expectEqual(789, meta.sequence.consumer);
    try std.testing.expectEqual(10, meta.timestamp.nanoseconds);
    try std.testing.expectEqual(11, meta.num_pending);
}

/// Parse JetStream headers from a message and create JetStreamMessage wrapper
pub fn createJetStreamMessage(nc: *Connection, msg: *Message) !*JetStreamMessage {
    // Allocate the JetStreamMessage on the message's arena so it gets cleaned up automatically
    const js_msg = try msg.arena.allocator().create(JetStreamMessage);
    js_msg.* = JetStreamMessage{
        .msg = msg,
        .nc = nc,
    };

    // Parse JetStream metadata from reply subject
    if (msg.reply) |reply_subject| {
        try parseAckSubject(reply_subject, &js_msg.metadata);
    }

    return js_msg;
}

test "a push handler's deinit waits for the subscription's ack, then the message is freed once" {
    // Freed in the handler: still readable for the ack, freed by `endHandler`. The testing
    // allocator reports a leak if neither frees it and fails on a double free.
    var freed = Message.init(std.testing.allocator);
    const js = try createJetStreamMessage(undefined, &freed);
    js.lifetime.store(.in_handler, .release);
    js.deinit();
    try std.testing.expectEqual(JetStreamMessage.Lifetime.free_requested, js.lifetime.load(.acquire));
    js.endHandler();

    // Kept by the handler (to free later, from anywhere): handed back, freed by that deinit.
    var kept = Message.init(std.testing.allocator);
    const k = try createJetStreamMessage(undefined, &kept);
    k.lifetime.store(.in_handler, .release);
    k.endHandler();
    try std.testing.expectEqual(JetStreamMessage.Lifetime.owned, k.lifetime.load(.acquire));
    k.deinit();
}

test "F09 final ACK state is local and duplicate admission is rejected" {
    inline for (.{ JetStreamMessage.ack, JetStreamMessage.nak, JetStreamMessage.term }) |finalAck| {
        var nc = Connection.init(std.testing.allocator, std.testing.io, .{});
        defer nc.deinit();
        // No socket, reader or broker: admission to this queue must not be
        // confused with the remote acknowledgement of a delivered message.
        nc.status = .connected;
        var raw = Message.init(std.testing.allocator);
        defer raw.deinit();
        raw.reply = "$JS.ACK.AUDIT.D.1.1.1.123.0";
        var msg: JetStreamMessage = .{ .nc = &nc, .msg = &raw };
        try std.testing.expect(!msg.isAcked());
        try finalAck(&msg);
        try std.testing.expect(msg.isAcked());
        const admitted = nc.write_buffer.queue.getItemsAvailable();
        try std.testing.expect(admitted > 0);
        try std.testing.expectError(error.AlreadyAcked, finalAck(&msg));
        try std.testing.expectEqual(admitted, nc.write_buffer.queue.getItemsAvailable());
    }
}

test "F09 failed final ACK admission restores retry eligibility" {
    inline for (.{ JetStreamMessage.ack, JetStreamMessage.nak, JetStreamMessage.term }) |finalAck| {
        var nc = Connection.init(std.testing.allocator, std.testing.io, .{});
        defer nc.deinit();
        var raw = Message.init(std.testing.allocator);
        defer raw.deinit();
        raw.reply = "$JS.ACK.AUDIT.D.1.1.1.123.0";
        var msg: JetStreamMessage = .{ .nc = &nc, .msg = &raw };
        try std.testing.expectError(error.ConnectionClosed, finalAck(&msg));
        try std.testing.expect(!msg.isAcked());
        try std.testing.expectEqual(@as(usize, 0), nc.write_buffer.queue.getItemsAvailable());
        nc.status = .connected;
        try finalAck(&msg);
        try std.testing.expect(msg.isAcked());
    }
}

test "F09 progress remains repeatable without reserving the final ACK" {
    var nc = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer nc.deinit();
    nc.status = .connected;
    var raw = Message.init(std.testing.allocator);
    defer raw.deinit();
    raw.reply = "$JS.ACK.AUDIT.D.1.1.1.123.0";
    var msg: JetStreamMessage = .{ .nc = &nc, .msg = &raw };
    try msg.inProgress();
    const first = nc.write_buffer.queue.getItemsAvailable();
    try msg.inProgress();
    try std.testing.expect(nc.write_buffer.queue.getItemsAvailable() > first);
    try std.testing.expect(!msg.isAcked());
    try msg.ack();
    try std.testing.expect(msg.isAcked());
}

test "F09 absent reply preserves the existing no op acknowledgement" {
    var nc = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer nc.deinit();
    var raw = Message.init(std.testing.allocator);
    defer raw.deinit();
    var msg: JetStreamMessage = .{ .nc = &nc, .msg = &raw };
    try msg.ack();
    try msg.nak();
    try msg.term();
    try msg.inProgress();
    try std.testing.expect(!msg.isAcked());
    try std.testing.expectEqual(@as(usize, 0), nc.write_buffer.queue.getItemsAvailable());
}
