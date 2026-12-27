// Appended only to src/connection.zig in an isolated temporary copy.
test "audit publishMsg rejects a reply containing a protocol delimiter" {
    var connection = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer connection.deinit();
    connection.status = .connected;
    var message = Message.init(std.testing.allocator);
    defer message.deinit();
    message.subject = "audit.subject";
    message.reply = "reply\r\nPING";
    message.data = "x";
    try std.testing.expectError(error.InvalidSubject, connection.publishMsg(&message));
}

// Observation of a permitted client validation policy, not a normative failure.
test "audit observation wildcard publish is delegated to server" {
    var connection = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer connection.deinit();
    connection.status = .connected;
    try connection.publish("audit.*", "x");
}

test "audit drain retains inbound messages before server barrier" {
    var connection = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer connection.deinit();
    connection.status = .connected;
    const sub = try connection.subscribeSync("audit.drain");
    defer sub.deinit();
    // Keep drain pending, representing work already in progress.
    subscription_mod.incrementPending(sub, 0);
    defer subscription_mod.decrementPending(sub, 0);
    sub.drain();
    const message = try connection.newMsg();
    message.sid = sub.sid;
    message.subject = "audit.drain";
    message.data = "x";
    try connection.processMsg(message);
    try std.testing.expectEqual(@as(u32, 2), sub.pending_msgs.load(.acquire));
}
