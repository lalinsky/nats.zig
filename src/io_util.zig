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
const Io = std.Io;

/// Verify that the I/O backend provides the awake clock used for deadlines.
pub fn ensureAwakeClock(io: Io) Io.Clock.ResolutionError!void {
    const resolution = try Io.Clock.awake.resolution(io);
    if (resolution.nanoseconds == 0) return error.ClockUnavailable;
}

/// Verify that the I/O backend provides the real (wall) clock, used for
/// TLS certificate validation.
pub fn ensureRealClock(io: Io) Io.Clock.ResolutionError!void {
    const resolution = try Io.Clock.real.resolution(io);
    if (resolution.nanoseconds == 0) return error.ClockUnavailable;
}

/// Convert a timeout to an absolute deadline.
pub fn deadline(io: Io, timeout: Io.Timeout) Io.Timeout {
    return timeout.toDeadline(io);
}

/// Whether a deadline-form timeout has expired. `.none` never expires.
/// Callers must pass timeouts produced by `deadline` (or
/// `Io.Timeout.toDeadline`), never raw durations.
pub fn expired(io: Io, t: Io.Timeout) bool {
    return switch (t) {
        .none => false,
        .deadline => |d| d.untilNow(io).raw.nanoseconds >= 0,
        .duration => unreachable,
    };
}

/// Time until a deadline-form timeout, or null if it has expired.
/// `.none` never expires and returns `Io.Duration.max`.
pub fn remaining(io: Io, t: Io.Timeout) ?Io.Duration {
    switch (t) {
        .none => return .max,
        .deadline => |d| {
            const until = d.durationFromNow(io).raw;
            if (until.nanoseconds <= 0) return null;
            return until;
        },
        .duration => unreachable,
    }
}

/// The earlier of two deadline-form timeouts (`.none` counts as never).
pub fn earlierDeadline(a: Io.Timeout, b: Io.Timeout) Io.Timeout {
    if (a == .none) return b;
    if (b == .none) return a;
    return if (a.deadline.raw.nanoseconds <= b.deadline.raw.nanoseconds) a else b;
}

/// Monotonic timestamp for elapsed-time measurements.
pub fn now(io: Io) Io.Timestamp {
    return .now(io, .awake);
}

/// Race cancelable I/O against one absolute deadline. Both losing tasks are
/// joined before returning. Cleanup handles a success racing cancellation,
/// so callers returning a socket/message must not use a discard-only cancel.
/// CPU work, custom callbacks and allocators must themselves cooperate.
pub fn runWithDeadline(
    io: Io,
    timeout: Io.Timeout,
    comptime operation: anytype,
    args: std.meta.ArgsTuple(@TypeOf(operation)),
    comptime cleanup: anytype,
    comptime preserve_completed_on_timeout: bool,
) (Io.Cancelable || Io.ConcurrentError || error{Timeout} || @typeInfo(@typeInfo(@TypeOf(operation)).@"fn".return_type.?).error_union.error_set)!@typeInfo(@typeInfo(@TypeOf(operation)).@"fn".return_type.?).error_union.payload {
    const Result = @typeInfo(@TypeOf(operation)).@"fn".return_type.?;
    const bound = deadline(io, timeout);
    if (bound == .none) return @call(.auto, operation, args);
    if (expired(io, bound)) return error.Timeout;
    const Event = union(enum) { result: Result, timer: Io.Cancelable!void };
    var buffer: [2]Event = undefined;
    var select: Io.Select(Event) = .init(io, &buffer);
    defer while (select.cancel()) |event| switch (event) {
        .result => |result| cleanup(io, result),
        .timer => {},
    };
    try select.concurrent(.timer, Io.Timeout.sleep, .{ bound, io });
    try select.concurrent(.result, operation, args);
    return switch (try select.await()) {
        .result => |result| result,
        .timer => |result| blk: {
            try result;
            while (select.cancel()) |event| switch (event) {
                .result => |completed| {
                    if (preserve_completed_on_timeout) {
                        if (completed) |value| return value else |_| {}
                    }
                    cleanup(io, completed);
                },
                .timer => {},
            };
            break :blk error.Timeout;
        },
    };
}

pub fn discardVoid(_: Io, result: anyerror!void) void {
    _ = result catch {};
}

test "deadline cancellation cleans a resource returned by a losing operation" {
    const Exercise = struct {
        fn allocateLate(io: Io) !*u8 {
            const value = try std.testing.allocator.create(u8);
            // Simulate an operation which completed successfully as cancel
            // arrived, and therefore returns a resource instead of Canceled.
            io.sleep(.fromSeconds(3), .awake) catch {};
            return value;
        }
        fn cleanup(_: Io, result: anyerror!*u8) void {
            if (result) |value| std.testing.allocator.destroy(value) else |_| {}
        }
    };
    try std.testing.expectError(error.Timeout, runWithDeadline(std.testing.io, .{ .duration = .{ .raw = .fromMilliseconds(30), .clock = .awake } }, Exercise.allocateLate, .{std.testing.io}, Exercise.cleanup, false));
}

test "deadline none returns caller owned success without discarding it" {
    const Exercise = struct {
        fn allocate() !*u8 {
            const value = try std.testing.allocator.create(u8);
            value.* = 42;
            return value;
        }
        fn cleanup(_: Io, result: anyerror!*u8) void {
            if (result) |value| std.testing.allocator.destroy(value) else |_| {}
        }
    };
    const value = try runWithDeadline(std.testing.io, .none, Exercise.allocate, .{}, Exercise.cleanup, false);
    defer std.testing.allocator.destroy(value);
    try std.testing.expectEqual(@as(u8, 42), value.*);
}

test "deadline external cancellation joins and cleans a late resource" {
    const Exercise = struct {
        fn allocateLate(started: *Io.Event) !*u8 {
            const value = try std.testing.allocator.create(u8);
            started.set(std.testing.io);
            std.testing.io.sleep(.fromSeconds(3), .awake) catch {};
            return value;
        }
        fn cleanup(_: Io, result: anyerror!*u8) void {
            if (result) |value| std.testing.allocator.destroy(value) else |_| {}
        }
        fn run(started: *Io.Event) !*u8 {
            return runWithDeadline(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } }, allocateLate, .{started}, cleanup, false);
        }
    };
    var started: Io.Event = .unset;
    var task = try std.testing.io.concurrent(Exercise.run, .{&started});
    try started.wait(std.testing.io);
    try std.testing.expectError(error.Canceled, task.cancel(std.testing.io));
}

test "deadline already expired does not start the operation" {
    const Exercise = struct {
        fn run(called: *bool) !void {
            called.* = true;
        }
    };
    var called = false;
    const bound = deadline(std.testing.io, .{ .duration = .{ .raw = .zero, .clock = .awake } });
    try std.testing.expectError(error.Timeout, runWithDeadline(std.testing.io, bound, Exercise.run, .{&called}, discardVoid, false));
    try std.testing.expect(!called);
}
