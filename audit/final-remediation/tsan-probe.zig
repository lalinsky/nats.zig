const std = @import("std");

test "thread sanitizer runtime probe" {
    var value: std.atomic.Value(u32) = .init(0);
    value.store(1, .release);
    try std.testing.expectEqual(@as(u32, 1), value.load(.acquire));
}
