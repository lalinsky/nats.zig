// Copyright 2025 Lukas Lalinsky
// Copyright 2015-2020 The NATS Authors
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
const Message = @import("message.zig").Message;
const MessagePool = @import("message.zig").MessagePool;
const log = @import("log.zig").log;

/// Maximum size for control line operations (MSG arguments, INFO, ERR, etc.)
pub const MAX_CONTROL_LINE_SIZE = 4096;

pub const ParserState = enum {
    OP_START,
    OP_PLUS,
    OP_PLUS_O,
    OP_PLUS_OK,
    OP_MINUS,
    OP_MINUS_E,
    OP_MINUS_ER,
    OP_MINUS_ERR,
    OP_MINUS_ERR_SPC,
    MINUS_ERR_ARG,
    OP_M,
    OP_MS,
    OP_MSG,
    OP_MSG_SPC,
    MSG_ARG,
    MSG_ARG_LF,
    MSG_PAYLOAD,
    MSG_END,
    MSG_END_LF,
    OP_H,
    OP_P,
    OP_PI,
    OP_PIN,
    OP_PING,
    OP_PO,
    OP_PON,
    OP_PONG,
    OP_I,
    OP_IN,
    OP_INF,
    OP_INFO,
    OP_INFO_SPC,
    INFO_ARG,
};

pub const MsgArg = struct {
    msg: ?*Message = null,
    payload_buffer: []u8 = undefined,
    payload_pos: usize = 0,
};

// Forward declaration for connection
pub const Connection = @import("connection.zig").Connection;

pub const Parser = struct {
    /// Per-frame wire budgets, independent of the server's outbound max_payload.
    /// Zero explicitly disables a limit; it does not mean an empty frame.
    pub const Limits = struct {
        max_control_line: usize = 64 * 1024,
        max_payload: usize = 64 * 1024 * 1024, // Includes raw headers.
        max_headers: usize = 64 * 1024,
    };

    limits: Limits = .{},
    control_line_bytes: usize = 0,
    allocator: std.mem.Allocator,
    state: ParserState = .OP_START,
    after_space: usize = 0,
    drop: usize = 0,
    ma: MsgArg = .{},
    headers: bool = false,
    arg_buf_rec: std.ArrayList(u8), // The actual arg buffer storage
    arg_buf: ?*std.ArrayList(u8) = null, // Nullable pointer, null = fast path
    msg_pool: MessagePool,

    const Self = @This();

    pub fn init(allocator: std.mem.Allocator, io: std.Io) Self {
        return Self{
            .allocator = allocator,
            .arg_buf_rec = std.ArrayList(u8).empty,
            .msg_pool = MessagePool.init(allocator, io),
        };
    }

    pub fn deinit(self: *Self) void {
        self.arg_buf_rec.deinit(self.allocator);
        if (self.ma.msg) |msg| {
            msg.deinit();
        }
        self.msg_pool.deinit();
    }

    pub fn reset(self: *Self) void {
        self.state = .OP_START;
        self.control_line_bytes = 0;
        self.after_space = 0;
        self.drop = 0;
        self.headers = false;
        if (self.ma.msg) |msg| {
            msg.deinit();
        }
        self.ma = .{};
        self.arg_buf = null; // Reset to fast path
        self.arg_buf_rec.clearRetainingCapacity();
    }

    pub fn parse(self: *Self, conn: anytype, buf: []const u8) !void {
        // Until transfer to processMsg, the parser owns the pending message.
        // Rejecting a frame, including a failed header allocation, releases it.
        errdefer self.reset();
        var i: usize = 0;

        while (i < buf.len) {
            const b = buf[i];
            switch (self.state) {
                .MSG_PAYLOAD, .MSG_END, .MSG_END_LF => {},
                else => {
                    if (self.limits.max_control_line != 0 and self.control_line_bytes >= self.limits.max_control_line)
                        return error.ControlLineTooLong;
                    self.control_line_bytes +|= 1;
                },
            }

            switch (self.state) {
                .OP_START => {
                    switch (b) {
                        'M', 'm' => {
                            self.state = .OP_M;
                            self.headers = false;
                        },
                        'H', 'h' => {
                            self.state = .OP_H;
                            self.headers = true;
                        },
                        'P', 'p' => {
                            self.state = .OP_P;
                        },
                        '+' => {
                            self.state = .OP_PLUS;
                        },
                        '-' => {
                            self.state = .OP_MINUS;
                        },
                        'I', 'i' => {
                            self.state = .OP_I;
                        },
                        else => {
                            return error.InvalidProtocol;
                        },
                    }
                },

                .OP_H => switch (b) {
                    'M', 'm' => self.state = .OP_M,
                    else => return error.InvalidProtocol,
                },

                .OP_M => switch (b) {
                    'S', 's' => self.state = .OP_MS,
                    else => return error.InvalidProtocol,
                },

                .OP_MS => switch (b) {
                    'G', 'g' => self.state = .OP_MSG,
                    else => return error.InvalidProtocol,
                },

                .OP_MSG => switch (b) {
                    ' ', '\t' => self.state = .OP_MSG_SPC,
                    else => return error.InvalidProtocol,
                },

                .OP_MSG_SPC => {
                    switch (b) {
                        ' ', '\t' => {}, // Skip multiple spaces
                        else => {
                            self.state = .MSG_ARG;
                            self.after_space = i;
                            // Don't use arg_buf for fast path - let MSG_ARG handle it
                        },
                    }
                },

                .MSG_ARG => {
                    switch (b) {
                        '\r' => {
                            self.drop = 1;
                            self.state = .MSG_ARG_LF;
                        },
                        '\n' => return error.InvalidProtocol,
                        else => {
                            if (self.arg_buf) |arg_buf| try arg_buf.append(self.allocator, b);
                        },
                    }
                },

                .MSG_ARG_LF => {
                    if (b != '\n') return error.InvalidProtocol;
                    const args = if (self.arg_buf) |arg_buf|
                        arg_buf.items
                    else
                        buf[self.after_space .. i - self.drop];
                    try self.processMsgArgs(args);
                    self.control_line_bytes = 0;
                    self.drop = 0;
                    self.after_space = i + 1;
                    self.state = if (self.ma.payload_buffer.len == 0) .MSG_END else .MSG_PAYLOAD;
                    self.arg_buf = null;
                    self.arg_buf_rec.clearRetainingCapacity();
                },

                .MSG_PAYLOAD => {
                    const needed = self.ma.payload_buffer.len - self.ma.payload_pos;
                    const to_copy = @min(needed, buf.len - i);
                    @memcpy(self.ma.payload_buffer[self.ma.payload_pos..][0..to_copy], buf[i .. i + to_copy]);
                    self.ma.payload_pos += to_copy;
                    i += to_copy - 1;
                    if (self.ma.payload_pos == self.ma.payload_buffer.len) self.state = .MSG_END;
                },

                .MSG_END => {
                    if (b != '\r') return error.InvalidProtocol;
                    self.state = .MSG_END_LF;
                },

                .MSG_END_LF => {
                    if (b != '\n') return error.InvalidProtocol;
                    const msg = self.ma.msg orelse unreachable;
                    try msg.parseHeaders();
                    // The callback owns the message even if it returns an error.
                    // Clear parser ownership and state before making that call.
                    self.ma = .{};
                    self.drop = 0;
                    self.after_space = i + 1;
                    self.state = .OP_START;
                    try conn.processMsg(msg);
                },

                // PING/PONG parsing
                .OP_P => {
                    switch (b) {
                        'I', 'i' => self.state = .OP_PI,
                        'O', 'o' => self.state = .OP_PO,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_PI => {
                    switch (b) {
                        'N', 'n' => self.state = .OP_PIN,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_PIN => {
                    switch (b) {
                        'G', 'g' => self.state = .OP_PING,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_PING => {
                    switch (b) {
                        '\n' => {
                            try conn.processPing();
                            self.state = .OP_START;
                        },
                        else => {
                            // Skip characters until newline, like C parser
                        },
                    }
                },

                .OP_PO => {
                    switch (b) {
                        'N', 'n' => self.state = .OP_PON,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_PON => {
                    switch (b) {
                        'G', 'g' => self.state = .OP_PONG,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_PONG => {
                    switch (b) {
                        '\n' => {
                            try conn.processPong();
                            self.state = .OP_START;
                        },
                        else => {
                            // Skip characters until newline, like C parser
                        },
                    }
                },

                // +OK parsing
                .OP_PLUS => {
                    switch (b) {
                        'O', 'o' => self.state = .OP_PLUS_O,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_PLUS_O => {
                    switch (b) {
                        'K', 'k' => self.state = .OP_PLUS_OK,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_PLUS_OK => {
                    switch (b) {
                        '\n' => {
                            try conn.processOK();
                            self.drop = 0;
                            self.state = .OP_START;
                        },
                        else => {
                            // Skip characters until newline, like C parser
                        },
                    }
                },

                // -ERR parsing
                .OP_MINUS => {
                    switch (b) {
                        'E', 'e' => self.state = .OP_MINUS_E,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_MINUS_E => {
                    switch (b) {
                        'R', 'r' => self.state = .OP_MINUS_ER,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_MINUS_ER => {
                    switch (b) {
                        'R', 'r' => self.state = .OP_MINUS_ERR,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_MINUS_ERR => {
                    switch (b) {
                        ' ', '\t' => {
                            self.state = .OP_MINUS_ERR_SPC;
                        },
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_MINUS_ERR_SPC => {
                    switch (b) {
                        ' ', '\t' => {},
                        else => {
                            self.state = .MINUS_ERR_ARG;
                            self.after_space = i;
                            // Don't set up arg_buf yet - use fast path first
                        },
                    }
                },

                .MINUS_ERR_ARG => {
                    switch (b) {
                        '\r' => self.drop = 1,
                        '\n' => {
                            // Process error message using C-style two-mode approach
                            const err_msg = if (self.arg_buf) |arg_buf|
                                arg_buf.items // Slow path: accumulated from split buffer
                            else
                                buf[self.after_space .. i - self.drop]; // Fast path: direct slice

                            try conn.processErr(err_msg);

                            self.drop = 0;
                            self.after_space = i + 1;
                            self.state = .OP_START;

                            // Clear split buffer mode
                            if (self.arg_buf) |_| {
                                self.arg_buf = null;
                                self.arg_buf_rec.clearRetainingCapacity();
                            }
                        },
                        else => {
                            // Only accumulate if we're in split buffer mode
                            if (self.arg_buf) |arg_buf| {
                                try arg_buf.append(self.allocator, b);
                            }
                        },
                    }
                },

                // INFO parsing
                .OP_I => {
                    switch (b) {
                        'N', 'n' => self.state = .OP_IN,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_IN => {
                    switch (b) {
                        'F', 'f' => self.state = .OP_INF,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_INF => {
                    switch (b) {
                        'O', 'o' => self.state = .OP_INFO,
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_INFO => {
                    switch (b) {
                        ' ', '\t' => {
                            self.state = .OP_INFO_SPC;
                        },
                        else => return error.InvalidProtocol,
                    }
                },

                .OP_INFO_SPC => {
                    switch (b) {
                        ' ', '\t' => {},
                        else => {
                            self.state = .INFO_ARG;
                            self.after_space = i;
                            // Don't set up arg_buf yet - use fast path first
                        },
                    }
                },

                .INFO_ARG => {
                    switch (b) {
                        '\r' => self.drop = 1,
                        '\n' => {
                            // Process INFO JSON using C-style two-mode approach
                            const info_json = if (self.arg_buf) |arg_buf|
                                arg_buf.items // Slow path: accumulated from split buffer
                            else
                                buf[self.after_space .. i - self.drop]; // Fast path: direct slice

                            try conn.processInfo(info_json);

                            self.drop = 0;
                            self.after_space = i + 1;
                            self.state = .OP_START;

                            // Clear split buffer mode
                            if (self.arg_buf) |_| {
                                self.arg_buf = null;
                                self.arg_buf_rec.clearRetainingCapacity();
                            }
                        },
                        else => {
                            // Only accumulate if we're in split buffer mode
                            if (self.arg_buf) |arg_buf| {
                                try arg_buf.append(self.allocator, b);
                            }
                        },
                    }
                },
            }

            if (self.state == .OP_START) self.control_line_bytes = 0;
            i += 1;
        }

        // Check for split buffer scenarios (like C parser)
        if ((self.state == .MSG_ARG or self.state == .MSG_ARG_LF or
            self.state == .MINUS_ERR_ARG or
            self.state == .INFO_ARG) and
            self.arg_buf == null)
        {
            // We're in argument parsing state but haven't finished parsing
            // Set up arg_buf for next parse() call
            try self.setupArgBuf();
            const remaining_args = buf[self.after_space .. i - self.drop];
            try self.arg_buf.?.appendSlice(self.allocator, remaining_args);
        }
    }

    fn setupArgBuf(self: *Self) !void {
        self.arg_buf_rec.clearRetainingCapacity();
        self.arg_buf = &self.arg_buf_rec;
    }

    fn processMsgArgs(self: *Self, args: []const u8) !void {
        var parts = std.mem.tokenizeAny(u8, args, " \t");

        const subject = parts.next() orelse return error.InvalidProtocol;
        const sid_str = parts.next() orelse return error.InvalidProtocol;

        var reply: ?[]const u8 = null;
        var total_len_str: []const u8 = undefined;
        var hdr_len_str: ?[]const u8 = null;

        if (self.headers) {
            // HMSG: subject sid [reply] hdr_len total_len
            const third_part = parts.next() orelse return error.InvalidProtocol;
            const fourth_part = parts.next() orelse return error.InvalidProtocol;
            const fifth_part = parts.next();

            if (fifth_part) |fifth| {
                // 5 parts: subject sid reply hdr_len total_len
                reply = third_part;
                hdr_len_str = fourth_part;
                total_len_str = fifth;
            } else {
                // 4 parts: subject sid hdr_len total_len
                hdr_len_str = third_part;
                total_len_str = fourth_part;
            }
        } else {
            // MSG: subject sid [reply] size
            if (parts.next()) |next_part| {
                if (parts.next()) |size_part| {
                    // 4 parts: subject sid reply size
                    reply = next_part;
                    total_len_str = size_part;
                } else {
                    // 3 parts: subject sid size
                    total_len_str = next_part;
                }
            } else {
                return error.InvalidProtocol;
            }
        }

        if (parts.next() != null) return error.InvalidProtocol;

        const sid = try std.fmt.parseInt(u64, sid_str, 10);

        const total_len = try std.fmt.parseInt(usize, total_len_str, 10);

        var hdr_len: usize = 0;
        if (hdr_len_str) |str| {
            hdr_len = try std.fmt.parseInt(usize, str, 10);
        }

        if (hdr_len > total_len) {
            return error.InvalidProtocol;
        }

        // Reject hostile lengths before acquiring a message, duplicating
        // subjects/replies or allocating the advertised payload.
        if (self.limits.max_payload != 0 and total_len > self.limits.max_payload) return error.InboundPayloadTooLarge;
        if (self.limits.max_headers != 0 and hdr_len > self.limits.max_headers) return error.InboundHeadersTooLarge;

        var msg = try self.msg_pool.acquire();
        errdefer msg.deinit();

        const allocator = msg.arena.allocator();
        msg.subject = try allocator.dupe(u8, subject);
        if (reply) |r| {
            msg.reply = try allocator.dupe(u8, r);
        }
        msg.sid = sid;

        // pre-allocate full payload buffer
        var payload_buffer = try allocator.alloc(u8, total_len);

        msg.raw_headers = payload_buffer[0..hdr_len];
        msg.data = payload_buffer[hdr_len..];

        self.ma = MsgArg{
            .msg = msg,
            .payload_buffer = payload_buffer,
            .payload_pos = 0,
        };
    }
};

const MockConnection = struct {
    ping_count: u32 = 0,
    pong_count: u32 = 0,
    ok_count: u32 = 0,
    err_count: u32 = 0,
    info_count: u32 = 0,
    msg_count: u32 = 0,
    last_msg: ?*Message = null,
    last_err: []const u8 = "",
    last_info: []const u8 = "",
    parser_ref: ?*Parser = null,

    const Self = @This();

    pub fn processPing(self: *Self) !void {
        self.ping_count += 1;
    }

    pub fn processPong(self: *Self) !void {
        self.pong_count += 1;
    }

    pub fn processMsg(self: *Self, message: *Message) !void {
        self.msg_count += 1;
        // Store the message directly
        self.last_msg = message;
    }

    pub fn processOK(self: *Self) !void {
        self.ok_count += 1;
    }

    pub fn processErr(self: *Self, err_msg: []const u8) !void {
        self.err_count += 1;
        self.last_err = try std.testing.allocator.dupe(u8, err_msg);
    }

    pub fn processInfo(self: *Self, info_json: []const u8) !void {
        self.info_count += 1;
        self.last_info = try std.testing.allocator.dupe(u8, info_json);
    }

    pub fn deinit(self: *Self) void {
        if (self.last_msg) |msg| msg.deinit();
        if (self.last_err.len > 0) std.testing.allocator.free(self.last_err);
        if (self.last_info.len > 0) std.testing.allocator.free(self.last_info);
    }
};

test "parser ping pong" {
    const testing = std.testing;

    var parser = Parser.init(testing.allocator, std.testing.io);
    defer parser.deinit();

    var mock_conn = MockConnection{};
    defer mock_conn.deinit();

    try parser.parse(&mock_conn, "PING\r\n");
    try testing.expectEqual(1, mock_conn.ping_count);
    try testing.expectEqual(0, mock_conn.pong_count);

    try parser.parse(&mock_conn, "PONG\r\n");
    try testing.expectEqual(1, mock_conn.ping_count);
    try testing.expectEqual(1, mock_conn.pong_count);
}

test "parser ok" {
    const testing = std.testing;

    var parser = Parser.init(testing.allocator, std.testing.io);
    defer parser.deinit();

    var mock_conn = MockConnection{};
    defer mock_conn.deinit();

    try parser.parse(&mock_conn, "+OK\r\n");
    try testing.expectEqual(1, mock_conn.ok_count);
}

test "parser err" {
    const testing = std.testing;

    var parser = Parser.init(testing.allocator, std.testing.io);
    defer parser.deinit();

    var mock_conn = MockConnection{};
    defer mock_conn.deinit();

    try parser.parse(&mock_conn, "-ERR 'Unknown Protocol Operation'\r\n");
    try testing.expectEqual(1, mock_conn.err_count);
    try testing.expectEqualStrings("'Unknown Protocol Operation'", mock_conn.last_err);
}

test "parser info" {
    const testing = std.testing;

    var parser = Parser.init(testing.allocator, std.testing.io);
    defer parser.deinit();

    var mock_conn = MockConnection{};
    defer mock_conn.deinit();

    const info_json = "{\"server_id\":\"test\",\"version\":\"2.0.0\"}";
    const full_info = "INFO " ++ info_json ++ "\r\n";
    try parser.parse(&mock_conn, full_info);
    try testing.expectEqual(1, mock_conn.info_count);
    try testing.expectEqualStrings(info_json, mock_conn.last_info);
}

test "parser msg" {
    const testing = std.testing;

    var parser = Parser.init(testing.allocator, std.testing.io);
    defer parser.deinit();

    var mock_conn = MockConnection{};
    defer mock_conn.deinit();

    try parser.parse(&mock_conn, "MSG foo 1 5\r\nhello\r\n");
    try testing.expectEqual(1, mock_conn.msg_count);
    try testing.expectEqualStrings("hello", mock_conn.last_msg.?.data);
    // Test that subject is parsed correctly (would fail if first char dropped)
    try testing.expectEqualStrings("foo", mock_conn.last_msg.?.subject);
}

test "parser msg with reply" {
    const testing = std.testing;

    var parser = Parser.init(testing.allocator, std.testing.io);
    defer parser.deinit();

    var mock_conn = MockConnection{ .parser_ref = &parser };
    defer mock_conn.deinit();

    try parser.parse(&mock_conn, "MSG foo 1 reply.bar 5\r\nhello\r\n");
    try testing.expectEqual(1, mock_conn.msg_count);
    try testing.expectEqualStrings("hello", mock_conn.last_msg.?.data);
}

test "parser hmsg" {
    const testing = std.testing;

    var parser = Parser.init(testing.allocator, std.testing.io);
    defer parser.deinit();

    var mock_conn = MockConnection{ .parser_ref = &parser };
    defer mock_conn.deinit();

    try parser.parse(&mock_conn, "HMSG foo 1 22 27\r\nNATS/1.0\r\nFoo: Bar\r\n\r\nhello\r\n");
    try testing.expectEqual(1, mock_conn.msg_count);
    try testing.expectEqualStrings("hello", mock_conn.last_msg.?.data);
}

fn parseInChunks(parser: *Parser, conn: *MockConnection, data: []const u8, chunk_size: usize) !void {
    var offset: usize = 0;
    while (offset < data.len) {
        const end = @min(offset + chunk_size, data.len);
        try parser.parse(conn, data[offset..end]);
        offset = end;
    }
}

test "parser split msg" {
    const data = "MSG foo 1 11\r\nhello world\r\n";
    for (1..data.len) |chunk_size| {
        log.debug("chunk_size: {}", .{chunk_size});

        var parser = Parser.init(std.testing.allocator, std.testing.io);
        defer parser.deinit();

        var capture = MockConnection{};
        defer capture.deinit();

        try parseInChunks(&parser, &capture, data, chunk_size);

        try std.testing.expectEqual(1, capture.msg_count);
        try std.testing.expectEqualStrings("foo", capture.last_msg.?.subject);
        try std.testing.expectEqualStrings("hello world", capture.last_msg.?.data);
    }
}

test "parser split hmsg" {
    const data = "HMSG foo 1 22 27\r\nNATS/1.0\r\nFoo: Bar\r\n\r\nhello\r\n";
    for (1..data.len) |chunk_size| {
        log.info("chunk_size: {}", .{chunk_size});

        var parser = Parser.init(std.testing.allocator, std.testing.io);
        defer parser.deinit();

        var capture = MockConnection{};
        defer capture.deinit();

        try parseInChunks(&parser, &capture, data, chunk_size);

        try std.testing.expectEqual(1, capture.msg_count);
        if (capture.last_msg) |msg| {
            try std.testing.expectEqualStrings("foo", msg.subject);
            try std.testing.expectEqualStrings("hello", msg.data);
            try std.testing.expectEqualStrings("Bar", msg.headerGet("Foo") orelse "");
        } else {
            try std.testing.expect(false);
        }
    }
}

test "parser split err" {
    const data = "-ERR Authentication Required\r\n";
    for (1..data.len) |chunk_size| {
        log.info("chunk_size: {}", .{chunk_size});

        var parser = Parser.init(std.testing.allocator, std.testing.io);
        defer parser.deinit();

        var capture = MockConnection{};
        defer capture.deinit();

        try parseInChunks(&parser, &capture, data, chunk_size);

        try std.testing.expectEqual(1, capture.err_count);
        try std.testing.expectEqualStrings("Authentication Required", capture.last_err);
    }
}

test "parser split info" {
    const data = "INFO {\"server_id\":\"test\",\"version\":\"2.0.0\"}\r\n";
    for (1..data.len) |chunk_size| {
        log.info("chunk_size: {}", .{chunk_size});

        var parser = Parser.init(std.testing.allocator, std.testing.io);
        defer parser.deinit();

        var capture = MockConnection{};
        defer capture.deinit();

        try parseInChunks(&parser, &capture, data, chunk_size);

        try std.testing.expectEqual(1, capture.info_count);
        try std.testing.expectEqualStrings("{\"server_id\":\"test\",\"version\":\"2.0.0\"}", capture.last_info);
    }
}

test "parser multiple lines" {
    const data = "INFO {\"server_id\":\"test\",\"version\":\"2.0.0\"}\r\n" ++
        "PING\r\nMSG foo 1 11\r\nhello world\r\n";

    for (1..data.len) |chunk_size| {
        log.info("chunk_size: {}", .{chunk_size});

        var parser = Parser.init(std.testing.allocator, std.testing.io);
        defer parser.deinit();

        var capture = MockConnection{};
        defer capture.deinit();

        try parseInChunks(&parser, &capture, data, chunk_size);

        try std.testing.expectEqual(1, capture.info_count);
        try std.testing.expectEqualStrings("{\"server_id\":\"test\",\"version\":\"2.0.0\"}", capture.last_info);

        try std.testing.expectEqual(1, capture.ping_count);

        try std.testing.expectEqual(1, capture.msg_count);
        if (capture.last_msg) |msg| {
            try std.testing.expectEqual(1, msg.sid);
            try std.testing.expectEqualStrings("foo", msg.subject);
            try std.testing.expectEqualStrings("hello world", msg.data);
        } else {
            try std.testing.expect(false);
        }
    }
}

test "parser regression valid MSG and HMSG at every pair of split points" {
    const cases = [_]struct { frame: []const u8, data: []const u8, reply: ?[]const u8 }{
        .{ .frame = "MSG foo 1 0\r\n\r\n", .data = "", .reply = null },
        .{ .frame = "msg\tfoo\t 1\t reply\t 1\r\nx\r\n", .data = "x", .reply = "reply" },
        .{ .frame = "HMSG foo 1 12 12\r\nNATS/1.0\r\n\r\n\r\n", .data = "", .reply = null },
        .{ .frame = "hmsg\tfoo 1\treply\t26\t27\r\nNATS/1.0\r\nX-Audit: yes\r\n\r\nx\r\n", .data = "x", .reply = "reply" },
    };
    for (cases) |case| {
        for (0..case.frame.len + 1) |first| {
            for (first..case.frame.len + 1) |second| {
                var parser = Parser.init(std.testing.allocator, std.testing.io);
                defer parser.deinit();
                var capture: MockConnection = .{};
                defer capture.deinit();
                try parser.parse(&capture, case.frame[0..first]);
                if (first < case.frame.len) try std.testing.expectEqual(@as(u32, 0), capture.msg_count);
                try parser.parse(&capture, case.frame[first..second]);
                if (second < case.frame.len) try std.testing.expectEqual(@as(u32, 0), capture.msg_count);
                try parser.parse(&capture, case.frame[second..]);
                try std.testing.expectEqual(@as(u32, 1), capture.msg_count);
                try std.testing.expectEqualStrings(case.data, capture.last_msg.?.data);
                if (case.reply) |reply| try std.testing.expectEqualStrings(reply, capture.last_msg.?.reply.?);
                if (std.mem.startsWith(u8, case.frame, "hmsg")) {
                    try std.testing.expectEqualStrings("yes", capture.last_msg.?.headerGet("X-Audit").?);
                }
            }
        }
    }
}

test "parser regression malformed delimiters and surplus arguments never deliver" {
    const frames = [_][]const u8{
        "MSG foo 1 1\r\nxZZ\r\n",
        "MSG foo 1 1\r\nx\n",
        "MSG foo 1 0\r\n\n",
        "MSG foo 1 0\r\n\rX",
        "MSG foo 1 0\n\r\n",
        "MSG foo 1 0\rX\r\n",
        "MSG foo 1 reply 1 extra\r\nx\r\n",
        "HMSG foo 1 reply 12 12 extra\r\nNATS/1.0\r\n\r\n\r\n",
        "HMSG foo 1 12 12\r\nNATS/1.0\r\n\r\nZZ\r\n",
    };
    for (frames) |frame| {
        for (0..frame.len + 1) |split| {
            var parser = Parser.init(std.testing.allocator, std.testing.io);
            defer parser.deinit();
            var capture: MockConnection = .{};
            defer capture.deinit();
            const result = result: {
                parser.parse(&capture, frame[0..split]) catch |err| break :result err;
                break :result parser.parse(&capture, frame[split..]);
            };
            try std.testing.expectError(error.InvalidProtocol, result);
            try std.testing.expectEqual(@as(u32, 0), capture.msg_count);
            try std.testing.expectEqual(null, parser.ma.msg);
            // Errors discard the incomplete frame and leave reusable state.
            try parser.parse(&capture, "MSG foo 1 0\r\n\r\n");
            try std.testing.expectEqual(@as(u32, 1), capture.msg_count);
        }
    }
}

test "parser regression reset releases partial payload and trailer ownership" {
    for ([_][]const u8{ "MSG foo 1 5\r\nhe", "MSG foo 1 1\r\nx", "MSG foo 1 0\r\n\r" }) |prefix| {
        var parser = Parser.init(std.testing.allocator, std.testing.io);
        defer parser.deinit();
        var capture: MockConnection = .{};
        defer capture.deinit();
        try parser.parse(&capture, prefix);
        try std.testing.expectEqual(@as(u32, 0), capture.msg_count);
        try std.testing.expect(parser.ma.msg != null);
        parser.reset();
        try std.testing.expectEqual(null, parser.ma.msg);
        try parser.parse(&capture, "MSG foo 1 0\r\n\r\n");
        try std.testing.expectEqual(@as(u32, 1), capture.msg_count);
    }
}

test "parser regression callback owns the message even on error" {
    const Consumer = struct {
        calls: usize = 0,
        pub fn processMsg(self: *@This(), msg: *Message) !void {
            self.calls += 1;
            msg.deinit();
            return error.ConsumerFailed;
        }
        pub fn processPing(_: *@This()) !void {}
        pub fn processPong(_: *@This()) !void {}
        pub fn processOK(_: *@This()) !void {}
        pub fn processInfo(_: *@This(), _: []const u8) !void {}
        pub fn processErr(_: *@This(), _: []const u8) !void {}
    };
    var parser = Parser.init(std.testing.allocator, std.testing.io);
    defer parser.deinit();
    var consumer: Consumer = .{};
    try std.testing.expectError(error.ConsumerFailed, parser.parse(&consumer, "MSG foo 1 1\r\nx\r\n"));
    try std.testing.expectEqual(@as(usize, 1), consumer.calls);
    try std.testing.expectEqual(null, parser.ma.msg);
    try parser.parse(&consumer, "PING\r\n");
}

test "parser regression fragmented headers clean up at every allocation failure" {
    const Exercise = struct {
        fn run(allocator: std.mem.Allocator) !void {
            const headers = "NATS/1.0 503 No Responders\r\nX-Audit: yes\r\n\r\n";
            const frame = std.fmt.comptimePrint("HMSG audit.subject 1 audit.reply {d} {d}\r\n{s}payload\r\n", .{ headers.len, headers.len + 7, headers });
            var parser = Parser.init(allocator, std.testing.io);
            defer parser.deinit();
            var capture: MockConnection = .{};
            defer capture.deinit();
            try parser.parse(&capture, frame[0..17]);
            try parser.parse(&capture, frame[17..]);
            try std.testing.expectEqual(@as(u32, 1), capture.msg_count);
            try std.testing.expectEqualStrings("payload", capture.last_msg.?.data);
            try std.testing.expectEqualStrings("yes", capture.last_msg.?.headerGet("X-Audit").?);
        }
    };
    var baseline = std.testing.FailingAllocator.init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try Exercise.run(baseline.allocator());
    const allocation_count = baseline.alloc_index;
    try std.testing.expectEqual(baseline.allocated_bytes, baseline.freed_bytes);
    for (0..allocation_count) |index| {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{
            .fail_index = index,
            .resize_fail_index = 0,
        });
        // Arenas may retry a smaller growth allocation, and pool retention
        // is best-effort. Recovery is valid only if the full message remains
        // correct; OutOfMemory must also unwind every owned allocation.
        Exercise.run(failing.allocator()) catch |err| switch (err) {
            error.OutOfMemory => {},
            else => return err,
        };
        try std.testing.expect(failing.has_induced_failure);
        try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
    }
}

test "budget rejects advertised payload and header sizes before any allocation" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var parser = Parser.init(failing.allocator(), std.testing.io);
    defer parser.deinit();
    parser.limits = .{ .max_payload = 32, .max_headers = 12 };
    var capture: MockConnection = .{};
    defer capture.deinit();
    try std.testing.expectError(error.InboundPayloadTooLarge, parser.parse(&capture, "MSG foo 1 33\r\n"));
    try std.testing.expectError(error.InboundHeadersTooLarge, parser.parse(&capture, "HMSG foo 1 13 13\r\n"));
    const huge = std.fmt.comptimePrint("MSG foo 1 {d}\r\n", .{std.math.maxInt(usize)});
    try std.testing.expectError(error.InboundPayloadTooLarge, parser.parse(&capture, huge));
    try std.testing.expectEqual(@as(usize, 0), failing.allocated_bytes);
    try std.testing.expectEqual(@as(u32, 0), capture.msg_count);
}

test "budget fragmented control limits cover every control operation" {
    for ([_][]const u8{ "INFO {", "-ERR '", "MSG foo 1 ", "HMSG foo 1 ", "PING", "PONG", "+OK" }) |prefix| {
        for ([_]usize{ 1, 7, 64 }) |chunk| {
            var parser = Parser.init(std.testing.allocator, std.testing.io);
            defer parser.deinit();
            parser.limits.max_control_line = 32;
            var capture: MockConnection = .{};
            defer capture.deinit();
            var data: [64]u8 = @splat(' ');
            @memcpy(data[0..prefix.len], prefix);
            var offset: usize = 0;
            while (offset < 32) {
                const end = @min(32, offset + chunk);
                try parser.parse(&capture, data[offset..end]);
                offset = end;
            }
            try std.testing.expectError(error.ControlLineTooLong, parser.parse(&capture, data[32..]));
            try std.testing.expectEqual(@as(u32, 0), capture.info_count + capture.err_count + capture.msg_count + capture.ping_count + capture.pong_count + capture.ok_count);
            try std.testing.expectEqual(@as(usize, 0), parser.control_line_bytes);
        }
    }
}

test "budget exact control boundary and independent payload boundaries" {
    const line = "HMSG foo 1 12 13\r\n";
    var parser = Parser.init(std.testing.allocator, std.testing.io);
    defer parser.deinit();
    parser.limits = .{ .max_control_line = line.len, .max_payload = 13, .max_headers = 12 };
    var capture: MockConnection = .{};
    defer capture.deinit();
    try parser.parse(&capture, line ++ "NATS/1.0\r\n\r\nx\r\nPING\r\n");
    try std.testing.expectEqualStrings("x", capture.last_msg.?.data);
    try std.testing.expectEqual(@as(u32, 1), capture.ping_count);
    try std.testing.expectEqual(@as(usize, 0), parser.control_line_bytes);
}

test "budget explicit zero limits preserve opt out" {
    var parser = Parser.init(std.testing.allocator, std.testing.io);
    defer parser.deinit();
    parser.limits = .{ .max_control_line = 0, .max_payload = 0, .max_headers = 0 };
    var capture: MockConnection = .{};
    defer capture.deinit();
    try parser.parse(&capture, "HMSG foo 1 reply 12 12\r\nNATS/1.0\r\n\r\n\r\n");
    try std.testing.expectEqual(@as(u32, 1), capture.msg_count);
}
