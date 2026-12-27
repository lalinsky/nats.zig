test "audit differential core guarantees" {
    var connection = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer connection.deinit();
    try connection.connect("AUDIT_URL");
    const sub = try connection.subscribeSync("audit.roundtrip");
    defer sub.deinit();
    try connection.flush();
    for (0..10) |_| try connection.publish("audit.roundtrip", "data");
    try connection.flush();
    const bound: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } };
    for (0..10) |_| {
        const msg = try sub.nextMsgTimeout(bound);
        defer msg.deinit();
        try std.testing.expectEqualStrings("data", msg.data);
    }
    var outbound = Message.init(std.testing.allocator);
    defer outbound.deinit();
    outbound.subject = "audit.roundtrip";
    outbound.data = "header-data";
    try outbound.headerSet("X-Audit", "value");
    try connection.publishMsg(&outbound);
    const received = try sub.nextMsgTimeout(bound);
    defer received.deinit();
    try std.testing.expectEqualStrings("value", received.headerGet("X-Audit").?);
    try std.testing.expectError(error.NoResponders, connection.request("audit.absent", "", bound));
    const oversized = try std.testing.allocator.alloc(u8, 1025);
    defer std.testing.allocator.free(oversized);
    @memset(oversized, 'x');
    try std.testing.expectError(error.MaxPayload, connection.publish("audit.roundtrip", oversized));
}
