//! Deliberately racy, disposable instrumentation control; never linked into the client.
const std = @import("std");

fn write(value: *u32) void {
    for (0..100_000) |_| value.* +%= 1;
}

test "thread sanitizer detects the deliberately racy control" {
    var value: u32 = 0;
    var task = try std.testing.io.concurrent(write, .{&value});
    write(&value);
    task.await(std.testing.io);
}
