// Appended only to src/parser.zig in an isolated temporary copy by run_parser_regressions.py.
// These assert protocol expectations; failures reproduce audit findings.
test "audit parser waits for complete frame before delivery" {
    var parser = Parser.init(std.testing.allocator, std.testing.io);
    defer parser.deinit();
    var capture = MockConnection{};
    defer capture.deinit();
    try parser.parse(&capture, "MSG foo 1 1\r\nx");
    try std.testing.expectEqual(@as(u32, 0), capture.msg_count);
    try parser.parse(&capture, "\r\n");
    try std.testing.expectEqual(@as(u32, 1), capture.msg_count);
}

test "audit parser rejects malformed payload trailer" {
    var parser = Parser.init(std.testing.allocator, std.testing.io);
    defer parser.deinit();
    var capture = MockConnection{};
    defer capture.deinit();
    try std.testing.expectError(error.InvalidProtocol, parser.parse(&capture, "MSG foo 1 1\r\nxZZ\r\n"));
}

test "audit parser accepts tab separated arguments" {
    var parser = Parser.init(std.testing.allocator, std.testing.io);
    defer parser.deinit();
    var capture = MockConnection{};
    defer capture.deinit();
    try parser.parse(&capture, "MSG foo\t1\t1\r\nx\r\n");
    try std.testing.expectEqual(@as(u32, 1), capture.msg_count);
}

test "audit parser rejects surplus arguments" {
    var parser = Parser.init(std.testing.allocator, std.testing.io);
    defer parser.deinit();
    var capture = MockConnection{};
    defer capture.deinit();
    try std.testing.expectError(error.InvalidProtocol, parser.parse(&capture, "MSG foo 1 reply 1 surplus\r\nx\r\n"));
}

test "audit parser preserves payload at every single split" {
    const frame = "HMSG foo 1 12 13\r\nNATS/1.0\r\n\r\nx\r\n";
    for (1..frame.len) |split| {
        var parser = Parser.init(std.testing.allocator, std.testing.io);
        defer parser.deinit();
        var capture = MockConnection{};
        defer capture.deinit();
        try parser.parse(&capture, frame[0..split]);
        try parser.parse(&capture, frame[split..]);
        try std.testing.expectEqual(@as(u32, 1), capture.msg_count);
        try std.testing.expectEqualStrings("x", capture.last_msg.?.data);
    }
}

test "audit parser accepts lowercase ping" {
    var parser = Parser.init(std.testing.allocator, std.testing.io);
    defer parser.deinit();
    var capture = MockConnection{};
    defer capture.deinit();
    try parser.parse(&capture, "ping\r\n");
    try std.testing.expectEqual(@as(u32, 1), capture.ping_count);
}
