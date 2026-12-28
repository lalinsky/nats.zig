const AuditFault = struct {
    const ReadLimits = if (@hasDecl(Parser, "Limits")) Parser.Limits else struct {};
    const Config = struct { url: []const u8, scenario: []const u8, ca: ?[]const u8 = null, token: ?[]const u8 = null, read_limits: ReadLimits = .{} };
    fn bound(ms: i64) Io.Timeout { return .{ .duration = .{ .raw = .fromMilliseconds(ms), .clock = .awake } }; }
    fn restored(_: *Connection) void { std.debug.print("AUDIT RESTORED\n", .{}); }
    fn task(nc: *Connection, completed: *std.atomic.Value(u32)) Io.Cancelable!void {
        return taskImpl(nc, completed) catch |err| {
            if (err == error.Canceled) return error.Canceled;
            std.debug.print("AUDIT TASK_ERROR {s}\n", .{@errorName(err)});
        };
    }
    fn taskImpl(nc: *Connection, completed: *std.atomic.Value(u32)) !void {
        for (0..20) |_| {
            const sub = try nc.subscribeSync("audit.churn");
            defer sub.deinit();
            const msg = try nc.request("audit.echo", "echo", bound(2000));
            defer msg.deinit();
            try std.testing.expectEqualStrings("echo", msg.data);
            _ = completed.fetchAdd(1, .monotonic);
        }
    }
    fn blockedRequest(nc: *Connection) void { const m = nc.request("audit.silent", "x", .none) catch return; m.deinit(); }
    fn publisher(nc: *Connection, accepted: *std.atomic.Value(u32)) void {
        const bytes = nc.allocator.alloc(u8, 1024 * 1024) catch return;
        defer nc.allocator.free(bytes);
        @memset(bytes, 'x');
        for (0..1000) |_| { nc.publish("audit.out", bytes) catch return; _ = accepted.fetchAdd(1, .monotonic); }
    }
    fn run() !void {
        const io = std.testing.io;
        const bytes = try Io.Dir.cwd().readFileAlloc(io, "audit-runtime.json", std.testing.allocator, .limited(65536));
        defer std.testing.allocator.free(bytes);
        const parsed = try std.json.parseFromSlice(Config, std.testing.allocator, bytes, .{});
        defer parsed.deinit();
        const cfg = parsed.value;
        const s = cfg.scenario;
        const restart = std.mem.startsWith(u8, s, "restart") or std.mem.eql(u8, s, "mem_restart");
        var options: ConnectionOptions = .{
            .timeout = bound(400), .ping_interval = if (std.mem.eql(u8, s, "backpressure")) .zero else .fromMilliseconds(100), .max_pings_out = 2,
            .reconnect = .{ .allow_reconnect = restart, .max_reconnect = 30, .reconnect_wait = .fromMilliseconds(50), .reconnect_jitter = .zero },
            .callbacks = .{ .reconnected_cb = restored }, .write_buffer_limit = 2 * 1024 * 1024,
            .token = cfg.token, .tls = if (cfg.ca) |ca| .{ .ca_file = ca } else null,
        };
        if (@hasField(ConnectionOptions, "read_limits")) options.read_limits = cfg.read_limits;
        var nc = Connection.init(std.testing.allocator, io, options);
        defer nc.deinit();
        nc.connect(cfg.url) catch |err| { std.debug.print("AUDIT CONNECT_ERROR {s}\n", .{@errorName(err)}); return; };
        std.debug.print("AUDIT CONNECTED\n", .{});
        if (std.mem.startsWith(u8, s, "tls_") or std.mem.eql(u8, s, "auth_wrong") or std.mem.startsWith(u8, s, "stalled_")) return;
        if (std.mem.eql(u8, s, "concurrent")) {
            var completed: std.atomic.Value(u32) = .init(0);
            var group: Io.Group = .init;
            defer group.cancel(io);
            for (0..4) |_| try group.concurrent(io, task, .{ &nc, &completed });
            try group.await(io);
            std.debug.print("AUDIT COMPLETED {d}\n", .{completed.load(.acquire)}); return;
        }
        if (std.mem.eql(u8, s, "cancel")) {
            for (0..20) |_| {
                var t = try io.concurrent(blockedRequest, .{&nc});
                try io.sleep(.fromMilliseconds(10), .awake);
                t.cancel(io);
            }
            const m = try nc.request("audit.echo", "echo", bound(1000)); m.deinit();
            nc.response_manager.pending_mutex.lockUncancelable(io);
            const pending = nc.response_manager.pending_responses.count();
            nc.response_manager.pending_mutex.unlock(io);
            std.debug.print("AUDIT CANCELED 20 PENDING {d}\n", .{pending}); return;
        }
        if (std.mem.eql(u8, s, "backpressure")) {
            var accepted: std.atomic.Value(u32) = .init(0);
            var t = try io.concurrent(publisher, .{&nc, &accepted});
            try io.sleep(.fromMilliseconds(500), .awake);
            nc.close(); t.cancel(io);
            std.debug.print("AUDIT PRESSURE_ACCEPTED {d}\n", .{accepted.load(.acquire)});
            std.debug.print("AUDIT CLOSED_UNDER_PRESSURE\n", .{}); return;
        }
        if (std.mem.eql(u8, s, "publish_ack_loss")) {
            var js = nc.jetstream(.{ .request_timeout = bound(400) });
            if (js.publish("audit.data", "stored", .{ .msg_id = "audit-stable-id" })) |result_| {
                var result = result_; result.deinit(); std.debug.print("AUDIT FIRST_ACK_OK\n", .{});
            } else |err| { std.debug.print("AUDIT FIRST_ACK_ERROR {s}\n", .{@errorName(err)}); }
            var retry = try js.publish("audit.data", "stored", .{ .msg_id = "audit-stable-id" }); defer retry.deinit();
            std.debug.print("AUDIT RETRY_SEQ {d} DUPLICATE {any}\n", .{retry.value.seq, retry.value.duplicate}); return;
        }
        if (std.mem.eql(u8, s, "ack_loss") or std.mem.eql(u8, s, "ack_control") or std.mem.eql(u8, s, "restart_pull") or std.mem.eql(u8, s, "mem_restart")) {
            var js = nc.jetstream(.{ .request_timeout = bound(1000) });
            const pull = try js.pullSubscribe("audit.data", "D", .{ .stream = "AUDIT" }); defer pull.deinit();
            std.debug.print("AUDIT READY\n", .{});
            var batch = pull.fetch(1, bound(4000)) catch |err| retry: {
                std.debug.print("AUDIT FETCH_ERROR {s}\n", .{@errorName(err)});
                if (!restart) return;
                for (0..100) |_| {
                    if (nc.reconnect_epoch.load(.acquire) > 0) break;
                    try io.sleep(.fromMilliseconds(30), .awake);
                }
                std.debug.print("AUDIT REISSUING\n", .{});
                break :retry pull.fetch(1, bound(3000)) catch |retry_err| { std.debug.print("AUDIT RETRY_FETCH_ERROR {s}\n", .{@errorName(retry_err)}); return; };
            }; defer batch.deinit();
            std.debug.print("AUDIT FETCHED {d}\n", .{batch.messages.len});
            if (batch.messages.len == 0) return;
            const first = batch.messages[0];
            try first.ack(); try nc.flush();
            std.debug.print("AUDIT ACK_RETURNED SEQ {d}\n", .{first.metadata.sequence.stream});
            if (restart) return;
            var second = pull.fetch(1, bound(800)) catch |err| { std.debug.print("AUDIT SECOND_ERROR {s}\n", .{@errorName(err)}); return; }; defer second.deinit();
            std.debug.print("AUDIT REDELIVERED {d}\n", .{second.messages.len});
            if (second.messages.len > 0) { std.debug.print("AUDIT REDELIVERY_SEQ {d} DELIVERIES {d}\n", .{second.messages[0].metadata.sequence.stream, second.messages[0].metadata.num_delivered}); try second.messages[0].ack(); try nc.flush(); }
            return;
        }
        const sub = try nc.subscribeSync("audit.data"); defer sub.deinit();
        if (std.mem.eql(u8, s, "slow")) sub.setPendingLimits(8, 0);
        try nc.flush(); std.debug.print("AUDIT READY\n", .{});
        if (std.mem.eql(u8, s, "drain")) { sub.drain(); nc.flush() catch {}; }
        if (std.mem.eql(u8, s, "slow")) try io.sleep(.fromMilliseconds(600), .awake);
        if (std.mem.eql(u8, s, "blackhole")) {
            try io.sleep(.fromMilliseconds(800), .awake);
            std.debug.print("AUDIT STATUS {s}\n", .{@tagName(nc.getStatus())}); return;
        }
        if (std.mem.eql(u8, s, "restart_core")) {
            const first = try sub.nextMsgTimeout(bound(3000)); defer first.deinit();
            std.debug.print("AUDIT FIRST {s}\n", .{first.data});
            const second = sub.nextMsgTimeout(bound(6000)) catch |err| { std.debug.print("AUDIT SECOND_ERROR {s}\n", .{@errorName(err)}); return; }; defer second.deinit();
            std.debug.print("AUDIT SECOND {s}\n", .{second.data}); return;
        }
        var received: usize = 0;
        var errors: usize = 0;
        while (true) {
            const msg = sub.nextMsgTimeout(bound(if (received == 0) 1200 else 200)) catch |err| {
                std.debug.print("AUDIT RECEIVE_ERROR {s}\n", .{@errorName(err)});
                if (err == error.SlowConsumer) { errors += 1; continue; }
                break;
            };
            defer msg.deinit();
            received += 1;
            std.debug.print("AUDIT MESSAGE {d} BYTES {d} HEADER {s} DATA {s}\n", .{received, msg.data.len, msg.headerGet("X-Audit") orelse "-", msg.data});
            if (received >= 64) break;
        }
        std.debug.print("AUDIT RECEIVED {d} DROPPED {d} LOSS_ERRORS {d}\n", .{received, sub.dropped(), errors});
    }
};
test "audit fault worker" { try AuditFault.run(); }
