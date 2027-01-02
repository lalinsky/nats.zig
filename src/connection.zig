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
const net = std.Io.net;
const Allocator = std.mem.Allocator;
const ArrayList = std.ArrayList;
const Parser = @import("parser.zig").Parser;
const inbox = @import("inbox.zig");
const Message = @import("message.zig").Message;
const MessageList = @import("message.zig").MessageList;
const subscription_mod = @import("subscription.zig");
const Subscription = subscription_mod.Subscription;
const MsgHandler = subscription_mod.MsgHandler;
const server_pool_mod = @import("server_pool.zig");
const ServerPool = server_pool_mod.ServerPool;
const Server = server_pool_mod.Server;
const jetstream_mod = @import("jetstream.zig");
const JetStream = jetstream_mod.JetStream;
const JetStreamOptions = jetstream_mod.JetStreamOptions;
const build_options = @import("build_options");
const ConcurrentWriteBuffer = @import("queue.zig").ConcurrentWriteBuffer;
const ResponseManager = @import("response_manager.zig").ResponseManager;
const RequestHandle = @import("response_manager.zig").RequestHandle;
const MAX_CONTROL_LINE_SIZE = @import("parser.zig").MAX_CONTROL_LINE_SIZE;
const validation = @import("validation.zig");
const nkeys = @import("nkeys.zig");
const creds_mod = @import("creds.zig");
const xsync = @import("xsync");
const tls = @import("tls");
const Io = std.Io;
const io_util = @import("io_util.zig");
const net_util = @import("net_util.zig");

const log = @import("log.zig").log;

pub const ServerVersion = struct {
    major: u32 = 0,
    minor: u32 = 0,
    update: u32 = 0,

    pub fn isAtLeast(self: ServerVersion, major: u32, minor: u32, update: u32) bool {
        return (self.major > major) or
            (self.major == major and self.minor > minor) or
            (self.major == major and self.minor == minor and self.update >= update);
    }

    pub fn parse(version_str: ?[]const u8) ServerVersion {
        var result = ServerVersion{};

        if (version_str) |str| {
            var iter = std.mem.splitSequence(u8, str, ".");

            if (iter.next()) |major_str| {
                result.major = std.fmt.parseInt(u32, major_str, 10) catch 0;
            }
            if (iter.next()) |minor_str| {
                result.minor = std.fmt.parseInt(u32, minor_str, 10) catch 0;
            }
            if (iter.next()) |update_str| {
                result.update = std.fmt.parseInt(u32, update_str, 10) catch 0;
            }
        }

        return result;
    }
};

pub const ServerInfo = struct {
    server_id: ?[]const u8 = null,
    version: ?[]const u8 = null,
    host: ?[]const u8 = null,
    port: i32 = 4222,
    auth_required: bool = false,
    tls_required: bool = false,
    tls_available: bool = false,
    max_payload: i64 = 1048576,
    connect_urls: ?[][]const u8 = null,
    proto: i32 = 1,
    client_id: u64 = 0,
    nonce: ?[]const u8 = null,
    client_ip: ?[]const u8 = null,
    ldm: bool = false, // lame_duck_mode
    headers: bool = false,

    // Parsed version for easy comparison (like C implementation's srvVersion)
    parsed_version: ServerVersion = .{},
};

pub const ConnectionClosedError = error{
    ConnectionClosed,
};

pub const PublishError = error{
    MaxPayload,
    InvalidSubject,
    DrainInProgress,
} || ConnectionClosedError || std.mem.Allocator.Error;

pub const ConnectionError = error{
    ConnectionFailed,
    ConnectionClosed,
    Timeout,
    InvalidUrl,
    AuthFailed,
    InvalidProtocol,
    /// The server's first protocol line was not an INFO.
    NoInfoReceived,
    OutOfMemory,
    NoResponders,
    ReconnectDisabled,
    AlreadyReconnecting,
    NotConnected,
    ManualReconnect,
    StaleConnection,
} || PublishError || ProtocolError || std.Thread.SpawnError || net.Stream.Reader.Error || net.Stream.Writer.Error;

// Protocol-specific errors from server -ERR messages (matching nats.go approach)
pub const ProtocolError = error{
    // Authentication/Authorization errors
    AuthorizationViolation, // "Authorization Violation"
    AuthExpired, // "User Authentication Expired"
    AuthRevoked, // "User Authentication Revoked"
    AccountAuthExpired, // "Account Authentication Expired"
    PermissionViolation, // "Permissions Violation"

    // Connection/Limit errors
    MaxConnectionsExceeded, // "maximum connections exceeded"
    ConnectionThrottling, // "Connection throttling is active"
    MaxPayloadViolation, // "Maximum Payload Violation"
    MaxSubscriptionsExceeded, // "maximum subscriptions exceeded"

    // Protocol errors
    SecureConnectionRequired, // "Secure Connection - TLS Required"
    InvalidClientProtocol, // "invalid client protocol"
    UnknownProtocolOperation, // "Unknown Protocol Operation"
    InvalidPublishSubject, // "Invalid Publish Subject"
    NoRespondersRequiresHeaders, // "no responders requires headers support"

    // Account errors
    FailedAccountRegistration, // "Failed Account Registration"

    // Generic fallback
    UnknownServerError, // For unrecognized -ERR messages
};

pub const ConnectionStatus = enum {
    /// Allocated and ready for its one allowed call to connect().
    initialized,
    closed,
    connecting,
    connected,
    reconnecting,
    connection_failed,
};

pub const DrainState = enum(u8) {
    not_draining = 0,
    draining_subs = 1,
    draining_pubs = 2,
    drain_complete = 3,
};

pub const HandshakeState = enum {
    not_started,
    waiting_for_info,
    waiting_for_pong,
    completed,
    failed,

    /// Returns true if handshake is currently in progress
    pub fn isInProgress(self: HandshakeState) bool {
        return switch (self) {
            .waiting_for_info, .waiting_for_pong => true,
            .not_started, .completed, .failed => false,
        };
    }

    /// Returns true if handshake is waiting for any server response
    pub fn isWaiting(self: HandshakeState) bool {
        return switch (self) {
            .waiting_for_info, .waiting_for_pong => true,
            .not_started, .completed, .failed => false,
        };
    }

    /// Returns true if handshake has finished (either success or failure)
    pub fn isFinished(self: HandshakeState) bool {
        return switch (self) {
            .completed, .failed => true,
            .not_started, .waiting_for_info, .waiting_for_pong => false,
        };
    }
};

pub const ReconnectOptions = struct {
    max_reconnect: u32 = 60,
    reconnect_wait: Io.Duration = .fromSeconds(2),
    reconnect_jitter: Io.Duration = .fromMilliseconds(100),
    reconnect_jitter_tls: Io.Duration = .fromSeconds(1),
    reconnect_buf_size: usize = 8 * 1024 * 1024,
    allow_reconnect: bool = true,
    custom_reconnect_delay_cb: ?*const fn (attempts: u32) Io.Duration = null,
};

pub const ConnectionCallbacks = struct {
    disconnected_cb: ?*const fn (*Connection) void = null,
    reconnected_cb: ?*const fn (*Connection) void = null,
    closed_cb: ?*const fn (*Connection) void = null,
    error_cb: ?*const fn (*Connection, []const u8) void = null,
    /// Called once per slow-consumer episode with the subscription that
    /// dropped a message and its cumulative dropped count. Invoked outside
    /// connection and queue locks; the subscription is retained for the
    /// duration of the call.
    slow_consumer_cb: ?*const fn (*Connection, *Subscription, u64) void = null,
};

const ExitReason = enum(u8) {
    none,
    reader_done,
    flusher_done,
    reconnect_requested,
    close_requested,
};

/// One-shot exit signal owned by a single `runConnection` iteration. The
/// reader loop, the flusher loop, and `reconnect()` all funnel into it; the
/// first signaler decides the exit reason and everyone else is a no-op.
const ExitSignal = struct {
    event: xsync.Event = .init,
    reason: std.atomic.Value(ExitReason) = .init(.none),
    /// Written by the winning signaler before the event is set.
    err: ?anyerror = null,

    fn signal(self: *ExitSignal, io: Io, reason: ExitReason, err: ?anyerror) void {
        if (self.reason.cmpxchgStrong(.none, reason, .acq_rel, .acquire) != null) {
            // Someone else already decided the exit reason and will set the
            // event; setting it here could wake the waiter before the winner
            // has published its error.
            return;
        }
        self.err = err;
        self.event.set(io);
    }
};

/// The pool-wide TLS decision: explicit options win, otherwise a single
/// explicit tls:// URL enables TLS with default options for every server
/// in the pool (matching the global `secure` flag of the official
/// clients). Null means plaintext everywhere.
fn resolveTlsOptions(options_tls: ?TlsOptions, pool: *ServerPool) ?TlsOptions {
    if (options_tls) |opts| return opts;
    if (pool.anyExplicitTls()) return TlsOptions{};
    return null;
}

/// TLS state for a single `runConnection` iteration.
///
/// The reader task performs the handshake, then splits the resulting cipher
/// into two independent `tls.nonblock.Connection` copies: `dec` is used only
/// by the reader (decrypt), `enc` only by the flusher (encrypt). The
/// encrypt and decrypt halves of a cipher are disjoint state, so the two
/// tasks run the crypto in parallel with no locking; the unused half of
/// each copy is simply inert (pinned by a round-trip test across a
/// KeyUpdate in tls_test.zig). The only cross-task signal is the peer's
/// key-update request, forwarded through the already-atomic
/// `key_update_requested` flags.
const TlsRuntime = struct {
    opts: TlsOptions,
    /// Host name for SNI and certificate verification. Points into the
    /// current server's parsed URL, which outlives the iteration.
    host: []const u8,

    /// Owned by the flusher after `transport_ready` is set.
    enc: tls.nonblock.Connection = undefined,
    /// Owned by the reader after the handshake completes.
    dec: tls.nonblock.Connection = undefined,

    /// Entropy source for the handshake and for TLS 1.2 record IVs. The
    /// 1.2 cipher state keeps a pointer to this beyond the handshake, so
    /// it must live exactly as long as enc and dec do.
    rng: std.Random.IoSource,

    /// Ciphertext buffer for the socket reader. Must hold a complete TLS
    /// record for steady-state reads, and a complete handshake flight
    /// (certificate chains included) during the handshake.
    read_buffer: []u8,
    /// Cleartext output for decrypt. Also reused as the send scratch for
    /// handshake flights, which finish before the first decrypt.
    cleartext_buffer: []u8,
    /// Ciphertext output for encrypt, sized for one maximum record plus a
    /// possible KeyUpdate record. The flusher encrypts straight out of
    /// the write queue's gathered slices: the queue stores bytes in
    /// large contiguous chunks, so the slices are already big enough to
    /// fill records without a staging copy.
    out_buffer: []u8,

    const read_buffer_size = 64 * 1024;
    const cleartext_buffer_size = 32 * 1024;
    const out_buffer_size = tls.output_buffer_len + 1024;

    /// Total size of the single backing allocation for the buffers
    /// (Connection.tls_buffers, allocated on the first TLS attempt and
    /// kept for the connection's lifetime).
    const buffers_size = read_buffer_size + cleartext_buffer_size + out_buffer_size;

    fn init(io: Io, opts: TlsOptions, host: []const u8, buffers: []u8) TlsRuntime {
        std.debug.assert(buffers.len == buffers_size);
        return .{
            .opts = opts,
            .host = host,
            .rng = .{ .io = io },
            .read_buffer = buffers[0..read_buffer_size],
            .cleartext_buffer = buffers[read_buffer_size..][0..cleartext_buffer_size],
            .out_buffer = buffers[read_buffer_size + cleartext_buffer_size ..][0..out_buffer_size],
        };
    }

    /// Forward the peer's key-update request from the decrypt copy to the
    /// encrypt copy, which sends the required KeyUpdate response before its
    /// next application-data record. Both flags are atomic in tls.zig.
    fn forwardKeyUpdateRequest(self: *TlsRuntime) void {
        if (@atomicLoad(bool, &self.dec.inner.key_update_requested, .monotonic)) {
            @atomicStore(bool, &self.dec.inner.key_update_requested, false, .monotonic);
            @atomicStore(bool, &self.enc.inner.key_update_requested, true, .monotonic);
        }
    }
};

/// Which cipher suites the ClientHello offers, and with them which TLS
/// versions the handshake can land on.
///
///   * `.default` — TLS 1.3 and 1.2, the 1.3 suites first, including 1.2's
///     older CBC suites. What tls.zig offers when nothing is said.
///   * `.secure` — TLS 1.3 and 1.2, recommended suites only: the CBC suites
///     are not offered.
///   * `.tls13` — TLS 1.3 only. The handshake is one round trip, there is no
///     1.2 fallback to negotiate, and a downgrade cannot be offered at all.
///     Refuse rather than fall back when the server has no 1.3.
pub const CipherSuites = enum { default, secure, tls13 };

pub const TlsOptions = struct {
    /// Path to a PEM CA bundle used to verify the server certificate,
    /// resolved against the current working directory. When null, the
    /// system trust store is used. Re-read on every (re)connect, so
    /// rotated certificates are picked up automatically.
    ca_file: ?[]const u8 = null,
    /// Path to a PEM client certificate (chain) presented to the server
    /// (mTLS), resolved against the current working directory. Requires
    /// `key_file`. Like `ca_file`, re-read on every (re)connect. With
    /// the server's `verify_and_map`, the certificate is also the
    /// authentication: the server maps its email SAN, DNS SAN, or
    /// subject DN to a configured user, and CONNECT needs no other
    /// credentials.
    cert_file: ?[]const u8 = null,
    /// Path to the PEM private key for `cert_file`.
    key_file: ?[]const u8 = null,
    /// Expected server name, used for SNI and certificate verification
    /// instead of the host from the URL. Useful when servers are dialed
    /// by IP address (discovered cluster members, for example) while
    /// their certificates carry host names.
    server_name: ?[]const u8 = null,
    /// Skip server certificate verification. Testing only.
    insecure_skip_verify: bool = false,
    /// Perform the TLS handshake before expecting the server INFO,
    /// for servers running in handshake-first mode or behind
    /// TLS-terminating proxies.
    handshake_first: bool = false,
    /// Which cipher suites to offer, and so which TLS versions can be
    /// negotiated. The default offers TLS 1.3 and 1.2; `.tls13` offers
    /// 1.3 alone.
    cipher_suites: CipherSuites = .default,
};

pub const ConnectionOptions = struct {
    name: ?[]const u8 = null,
    /// Total initial-connect/flush budget and each reconnect establishment
    /// budget. Includes cancelable DNS/dial, handshake and waiting stages.
    /// User callbacks/allocators must cooperate; timeout cleanup joins tasks.
    timeout: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(5000), .clock = .awake } },
    verbose: bool = false,
    send_asap: bool = false,
    reconnect: ReconnectOptions = .{},
    callbacks: ConnectionCallbacks = .{},
    trace: bool = false,
    no_responders: bool = true,
    max_scratch_size: usize = 1024 * 1024 * 10,
    ping_interval: Io.Duration = .fromSeconds(120), // .zero = disabled
    max_pings_out: u32 = 2, // max unanswered keep-alive PINGs

    /// High-water mark for bytes buffered on a live connection
    /// (0 = unlimited). When exceeded, publishers wait (cancelably,
    /// without holding connection locks) for the flusher to catch up,
    /// like the buffered writers in nats.go and nats.c. A single message
    /// larger than the limit is still accepted into an empty buffer, and
    /// small control frames (PING, SUB, ...) always go through.
    write_buffer_limit: usize = 8 * 1024 * 1024,

    /// Per-message wire budgets. Zero explicitly opts out of a particular
    /// safety limit. This does not bound aggregate subscription/arena RSS.
    read_limits: Parser.Limits = .{},

    // Authentication
    user: ?[]const u8 = null,
    password: ?[]const u8 = null,
    token: ?[]const u8 = null,
    token_handler: ?*const fn () []const u8 = null,
    /// NKey seed ("SU..."); the client signs the server nonce with it and
    /// sends the derived public key and signature in CONNECT.
    nkey_seed: ?[]const u8 = null,
    /// Path to a credentials (.creds) file containing the user JWT and the
    /// NKey seed. The file is re-read on every (re)connect, so rotated
    /// credentials are picked up automatically. Takes precedence over
    /// `user_jwt` and `nkey_seed`.
    user_creds: ?[]const u8 = null,
    /// The CONTENTS of a credentials (.creds) file, for a host that holds them in
    /// memory (an app that received them at enrollment) rather than on disk. Used when
    /// `user_creds` is not set; the caller owns the bytes and keeps them alive for the
    /// connection's lifetime (every handshake reads them).
    user_creds_content: ?[]const u8 = null,
    /// User JWT to present in CONNECT. Requires `nkey_seed` or
    /// `nkey_sign_cb` for signing the server nonce.
    user_jwt: ?[]const u8 = null,
    /// Public NKey ("U..."), for use with `nkey_sign_cb` so the seed never
    /// has to be in this process. Ignored when a seed or JWT is configured.
    nkey: ?[]const u8 = null,
    /// Custom signer: receives the server nonce and returns the raw Ed25519
    /// signature. Used with `nkey` (or `user_jwt`) instead of `nkey_seed`;
    /// a configured seed takes precedence.
    nkey_sign_cb: ?*const fn (nonce: []const u8) anyerror![64]u8 = null,

    /// Prefix for the inboxes this client generates — the reply subject of a
    /// request, and the delivery subject of a KV watcher, an object-store read
    /// or a pull consumer. Without its trailing dot; the dot is added.
    ///
    /// The default is every NATS client's `_INBOX`, and every client on an
    /// account then listens under one shared prefix, so a permission narrow
    /// enough to isolate replies cannot be written. A deployment that grants
    /// `_INBOX.<principal>.>` per principal sets this to `_INBOX.<principal>`
    /// and its replies stay inside that grant. Same option as nats.go's
    /// `CustomInboxPrefix`, nats.js's `inboxPrefix` and nats-py's
    /// `inbox_prefix`. Validated at connect: non-empty, no wildcard, no
    /// whitespace, no trailing dot, at most `inbox.max_prefix_len` bytes.
    inbox_prefix: []const u8 = inbox.default_prefix,

    /// TLS configuration. When set, every connection is upgraded to TLS
    /// after the plaintext INFO (or before it, with `handshake_first`).
    /// A `tls://` server URL enables TLS with default options even when
    /// this is null. Requires the `use_tls` build option (enabled by
    /// default); with TLS compiled out, connecting fails with
    /// error.TlsNotConfigured.
    tls: ?TlsOptions = null,
};

/// Maximum accepted size of a credentials file.
const max_creds_file_size = 1024 * 1024;

pub const Connection = struct {
    allocator: Allocator,

    /// The `std.Io` instance used for blocking and waking
    io: Io,

    options: ConnectionOptions,

    status: ConnectionStatus = .initialized,
    /// Set when the connection gave up because the server rejected the credentials
    /// twice (expired/revoked/violation). Readable after close so callers can turn
    /// "ConnectionClosed" into an actionable auth verdict.
    final_auth_error: ?anyerror = null,
    status_cond: xsync.Condition = .init,
    /// Latched when the first NATS handshake and restoration complete, so
    /// connect() cannot miss a short-lived `.connected` state if the socket
    /// drops again before its waiter reacquires the mutex.
    connected_once: bool = false,
    /// How many times this connection came back after a drop: bumped when a reconnect
    /// completes, before the reconnected callback. The server forgets whatever a client
    /// had parked on it (a pull request waiting for messages, see `PullRequest.epoch`),
    /// so state that lives on the server side can tell it is gone by this counter.
    /// u32, not u64: a 32-bit target (Android armv7) has no 64-bit atomics, and the
    /// epoch is only ever compared for equality.
    reconnect_epoch: std.atomic.Value(u32) = .init(0),

    // Exit signal of the current runConnection iteration (protected by mutex)
    exit_signal: ?*ExitSignal = null,

    // TLS state of the current runConnection iteration, null when the
    // current connection is plaintext (protected by mutex, like exit_signal)
    tls_rt: ?*TlsRuntime = null,

    // TLS decision for the whole server pool, resolved in connect() and
    // addServer() (protected by mutex). TLS is sticky: explicit options or
    // a single explicit tls:// URL upgrade every connection, including
    // servers discovered later through INFO connect_urls, which arrive as
    // bare host:port and would otherwise silently fall back to plaintext.
    resolved_tls: ?TlsOptions = null,

    // Single backing allocation for the TLS buffers, made by the manager
    // task on the first TLS connection attempt and reused across
    // reconnects (TLS is never downgraded); freed in deinit.
    tls_buffers: []u8 = &.{},

    // Server management
    server_pool: ServerPool,
    current_server: ?*Server = null, // Track current server like C library
    server_info: ServerInfo = .{}, // Current server info from INFO message
    server_info_arena: std.heap.ArenaAllocator, // Arena for server_info strings

    // Reconnection state
    pending_buffer: WriteBuffer,

    // Handshake state
    handshake_state: HandshakeState = .not_started,
    handshake_error: ?anyerror = null,
    handshake_cond: xsync.Condition = .init,

    // Connection manager task (owns reader/flusher tasks)
    manager_task: Io.Group = .init,

    // Main connection mutex (protects most fields).
    //
    // Lock order: `mutex` is always acquired before `subs_mutex`, never after.
    // Code holding `subs_mutex` must not call anything that takes `mutex` -
    // notably `unsubscribeInternal` and `Subscription.drain`. Collect what is
    // needed under `subs_mutex`, release it, then act (see `drain` and
    // `resendSubscriptions`).
    mutex: xsync.Mutex = .init,

    // PING/PONG flush tracking (simplified counter approach)
    outgoing_pings: u64 = 0,
    incoming_pongs: u64 = 0,
    pong_condition: xsync.Condition = .init,

    // PING/PONG keep-alive tracking
    ping_time: Io.Timestamp, // Time of the last keep-alive PING interval mark
    pings_out: std.atomic.Value(u32) = std.atomic.Value(u32).init(0), // Outstanding keep-alive pings (atomic)

    // Write buffer (thread-safe, 64KB chunk size)
    write_buffer: WriteBuffer,

    // Subscriptions
    next_sid: AtomicU64 = AtomicU64.init(1),
    subscriptions: std.AutoHashMap(u64, *Subscription),
    // Guards `subscriptions`. Acquired after `mutex` when both are held; see
    // the lock-order note on `mutex`.
    subs_mutex: xsync.Mutex = .init,
    // Every constructed Subscription, whether or not it is still registered in
    // `subscriptions`. Incremented by Subscription.create, decremented by
    // Subscription.destroy. Only deinit() reads it, to report subscriptions the
    // caller never released.
    live_subscriptions: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),

    // Response management (shared subscription for request/reply)
    response_manager: ResponseManager,

    // Connection draining
    drain_state: std.atomic.Value(DrainState) = std.atomic.Value(DrainState).init(.not_draining),
    drain_completion: xsync.Event = .init,
    drain_subscription_count: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    drain_ping_id: u64 = 0,

    scratch: std.heap.ArenaAllocator,

    // Parser
    parser: Parser,

    const Self = @This();
    const WriteBuffer = ConcurrentWriteBuffer(65536); // 64KB chunk size

    pub fn init(allocator: Allocator, io: Io, options: ConnectionOptions) Self {
        return Self{
            .allocator = allocator,
            .io = io,

            .options = options,
            .server_pool = ServerPool.init(allocator),
            .server_info_arena = std.heap.ArenaAllocator.init(allocator),
            .pending_buffer = WriteBuffer.init(allocator, io, .{ .max_size = options.reconnect.reconnect_buf_size }),
            .write_buffer = WriteBuffer.init(allocator, io, .{ .max_size = options.write_buffer_limit, .soft_limit = true }),
            .subscriptions = std.AutoHashMap(u64, *Subscription).init(allocator),
            .response_manager = ResponseManager.init(allocator, io, options.inbox_prefix),
            .parser = parser: {
                var value = Parser.init(allocator, io);
                value.limits = options.read_limits;
                break :parser value;
            },
            .scratch = std.heap.ArenaAllocator.init(allocator),
            .ping_time = io_util.now(io),
        };
    }

    /// Destroy the connection after joining all of its tasks.
    ///
    /// Do not call deinit() from a connection callback: callbacks may run on
    /// a connection-owned task, and an object cannot destroy the task that is
    /// currently executing it. Calling close() from callbacks is supported;
    /// call deinit() later from the connection's owner.
    pub fn deinit(self: *Self) void {
        self.close();
        self.manager_task.cancel(self.io);

        // Clean up response manager
        self.response_manager.deinit();

        // Drop the connection's reference to every still-registered
        // subscription. Detach them under subs_mutex before releasing: an
        // async subscription's handler task can still be running its own
        // teardown through unregisterSubscription, and iterating the table
        // unsynchronized races that on the hashmap's internals.
        //
        // The release itself happens after unlocking, as in
        // removeSubscriptionInternal: releasing the last reference destroys
        // the subscription, which joins its handler task, and that task can
        // be waiting on subs_mutex.
        var detached = ArrayList(*Subscription).empty;
        defer detached.deinit(self.allocator);
        {
            self.subs_mutex.lockUncancelable(self.io);
            defer self.subs_mutex.unlock(self.io);

            detached.ensureTotalCapacity(self.allocator, self.subscriptions.count()) catch {};

            var iter = self.subscriptions.valueIterator();
            while (iter.next()) |sub_ptr| {
                // Falling back to releasing under the lock is still better
                // than leaking the reference outright; an allocation failure
                // here means the process is already out of memory.
                detached.append(self.allocator, sub_ptr.*) catch sub_ptr.*.release();
            }
            self.subscriptions.clearRetainingCapacity();
        }

        for (detached.items) |sub| {
            sub.release(); // Release connection's ownership reference
        }

        // Only now free the table's storage. A handler task that was blocked
        // on subs_mutex during the loop above acquires it as soon as this
        // function unlocks and calls remove() on the table - harmless while
        // the table is merely empty, a use-after-free once its memory is
        // gone. Releasing first is what closes that window: the release that
        // destroys a subscription joins its handler task, so by this point
        // those tasks are done with the table.
        self.subscriptions.deinit();

        // Subscriptions are owned by their creator, not by the connection, so
        // anything still alive here is a reference the caller never released.
        // Destroying the connection under it would leave that subscription
        // pointing at freed connection state, so report it instead of letting
        // the use-after-free happen later somewhere unrelated.
        const live = self.live_subscriptions.load(.acquire);
        if (live != 0) std.debug.panic(
            "Connection.deinit() with {d} live subscription(s): call sub.deinit() " ++
                "on every subscription before destroying its connection",
            .{live},
        );

        // Clean up the buffers
        self.pending_buffer.deinit();
        self.write_buffer.deinit();

        // Clean up server pool
        self.server_pool.deinit();

        // Clean up server info arena
        self.server_info_arena.deinit();

        self.parser.deinit();
        self.scratch.deinit();

        self.allocator.free(self.tls_buffers);
    }

    fn resetScratch(self: *Self) void {
        _ = self.scratch.reset(.{ .retain_with_limit = self.options.max_scratch_size });
    }

    pub fn newMsg(self: *Self) !*Message {
        return self.parser.msg_pool.acquire();
    }

    pub fn connect(self: *Self, url: []const u8) !void {
        io_util.ensureAwakeClock(self.io) catch |err| {
            self.close();
            return err;
        };
        const deadline = io_util.deadline(self.io, self.options.timeout);
        var manager_started = false;
        return io_util.runWithDeadline(self.io, deadline, connectInternal, .{ self, url, &manager_started }, io_util.discardVoid, false) catch |err| {
            self.close();
            if (manager_started) self.manager_task.cancel(self.io);
            // An attempt timer can report generic pool failure while the
            // caller's timer is also ready. Keep the deadline verdict stable.
            if (err == error.ConnectionFailed and io_util.expired(self.io, deadline)) return error.Timeout;
            return err;
        };
    }

    fn connectInternal(self: *Self, url: []const u8, manager_started: *bool) !void {
        errdefer self.close();
        // Registered before the mutex-unlock defer below, so error unwinding
        // releases the mutex before synchronously joining the manager task.
        errdefer if (manager_started.*) self.manager_task.cancel(self.io);

        try io_util.ensureAwakeClock(self.io);

        // An inbox prefix that is not a usable subject would otherwise surface
        // as a silent permissions violation on the first reply.
        try inbox.validatePrefix(self.options.inbox_prefix);

        // Fail fast at the API boundary when TLS is requested but was
        // compiled out; tls:// URLs are additionally checked per attempt
        // in runConnection.
        if (self.options.tls != null and !build_options.use_tls) {
            return error.TlsNotConfigured;
        }

        // A client certificate needs its key and vice versa; catch the
        // misconfiguration here instead of on every handshake.
        if (self.options.tls) |tls_opts| {
            if ((tls_opts.cert_file == null) != (tls_opts.key_file == null)) {
                return error.MissingTlsKeyPair;
            }
        }

        // Validate credential options up front so a bad seed or an
        // unreadable credentials file fails immediately instead of
        // surfacing as a handshake error on every server.
        if (self.options.user_creds) |path| {
            const content = try Io.Dir.cwd().readFileAlloc(self.io, path, self.allocator, .limited(max_creds_file_size));
            defer {
                std.crypto.secureZero(u8, content);
                self.allocator.free(content);
            }
            const credentials = try creds_mod.parse(content);
            var seed_kp = try nkeys.SeedKeyPair.fromSeed(credentials.seed);
            seed_kp.wipe();
        } else if (self.options.user_creds_content) |content| {
            const credentials = try creds_mod.parse(content);
            var seed_kp = try nkeys.SeedKeyPair.fromSeed(credentials.seed);
            seed_kp.wipe();
        } else {
            if (self.options.user_jwt != null and self.options.nkey_seed == null and self.options.nkey_sign_cb == null) {
                // A JWT alone cannot authenticate; the nonce must be signed.
                return error.MissingNKeySeed;
            }
            if (self.options.nkey_seed) |seed| {
                var seed_kp = try nkeys.SeedKeyPair.fromSeed(seed);
                seed_kp.wipe();
            } else if (self.options.nkey_sign_cb != null and self.options.user_jwt == null and self.options.nkey == null) {
                // A signer without a JWT needs the public key to present.
                return error.MissingNKey;
            }
        }

        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        switch (self.status) {
            .initialized => {},
            .closed, .connection_failed => return error.ConnectionClosed,
            .connecting, .connected, .reconnecting => {
                log.err("Already connected", .{});
                return error.AlreadyConnected;
            },
        }

        self.status = .connecting;
        self.status_cond.broadcast(self.io);

        // The URL may be a comma-separated list of servers; the initial
        // connection tries them in order until one succeeds. The tls://
        // scheme is detected on the URLs themselves, not the pool: the
        // pool deduplicates by host:port, so a tls:// duplicate of a
        // plaintext URL never shows up in it.
        var added: usize = 0;
        var url_wants_tls = false;
        var url_it = std.mem.splitScalar(u8, url, ',');
        while (url_it.next()) |part| {
            const trimmed = std.mem.trim(u8, part, " \t");
            if (trimmed.len == 0) continue;
            if (std.mem.startsWith(u8, trimmed, "tls://")) url_wants_tls = true;
            _ = try self.server_pool.addServer(trimmed, false);
            added += 1;
        }
        if (added == 0) return error.InvalidUrl;

        // Only ever upgrade: addServer may have enabled TLS before connect.
        if (self.resolved_tls == null) {
            self.resolved_tls = resolveTlsOptions(self.options.tls, &self.server_pool);
            if (self.resolved_tls == null and url_wants_tls) {
                self.resolved_tls = TlsOptions{};
            }
        }
        if (self.resolved_tls != null) {
            if (!build_options.use_tls) return error.TlsNotConfigured;
            // Certificate validation needs the wall clock; catch an I/O
            // backend without one here instead of deep inside the first
            // handshake.
            try io_util.ensureRealClock(self.io);
        }

        try self.manager_task.concurrent(self.io, managerTask, .{self});
        manager_started.* = true;

        while (true) {
            if (self.status == .closed) return error.ConnectionClosed;
            if (self.connected_once) {
                // Routine: the caller asked to connect and it did. The URL form below
                // says the same thing once more; both are debug (NATS_ZIG_NOTES entry 9).
                log.debug("Connected successfully", .{});
                return;
            }

            switch (self.status) {
                .closed => return error.ConnectionClosed,
                .connection_failed => {
                    if (self.handshake_state == .failed) {
                        if (self.handshake_error) |err| {
                            return err;
                        }
                    }
                    return error.ConnectionFailed;
                },
                .connected => return,
                else => {
                    try self.status_cond.wait(self.io, &self.mutex);
                },
            }
        }
    }

    pub fn addServer(self: *Self, url: []const u8) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        if (self.status == .closed or self.status == .connection_failed) {
            return error.ConnectionClosed;
        }

        // Reject a tls:// URL up front when TLS is compiled out, before it
        // can mutate the pool.
        const trimmed = std.mem.trim(u8, url, " \t");
        const wants_tls = std.mem.startsWith(u8, trimmed, "tls://");
        if (wants_tls and !build_options.use_tls) {
            return error.TlsNotConfigured;
        }

        _ = try self.server_pool.addServer(url, false);

        // A tls:// URL upgrades the whole pool; TLS is never downgraded.
        // The scheme is taken from the URL itself, not the pool: the pool
        // deduplicates by host:port, so a tls:// URL for an already-pooled
        // plaintext server never shows up in it.
        if (self.resolved_tls == null) {
            if (wants_tls or self.server_pool.anyExplicitTls()) {
                self.resolved_tls = self.options.tls orelse TlsOptions{};
            }
        }
    }

    /// Close the connection.
    ///
    /// This is safe to call from any connection callback. It performs the
    /// terminal state transition and wakes all operations, but deliberately
    /// does not join manager_task: a callback may itself be running in that
    /// task (or in a reader task the manager is joining). deinit() is the
    /// synchronous join-and-destroy boundary.
    /// The auth error that terminally closed this connection, if any.
    pub fn lastAuthError(self: *Self) ?anyerror {
        return self.final_auth_error;
    }

    pub fn close(self: *Self) void {
        var callback: @TypeOf(self.options.callbacks.closed_cb) = null;
        defer if (callback) |cb| cb(self);

        // Debug, not info: this is the DELIBERATE close (the bridge's generation
        // producer opens a fresh connection per tick and closes it on the way out), and
        // at info the pair "Closing connection / Disconnected" reads like an incident
        // every cadence. A real drop logs "Connection failed: {err}" and the reconnect
        // machinery speaks at warn.
        log.debug("Closing connection", .{});

        self.mutex.lockUncancelable(self.io);
        if (self.status == .closed) {
            self.mutex.unlock(self.io);
            return;
        }

        const previous_status = self.status;

        // Claim the terminal transition before canceling the manager. This
        // prevents the manager's cancelation path from racing close() and
        // reporting a connection failure instead of an explicit close.
        self.status = .closed;
        self.status_cond.broadcast(self.io);
        self.handshake_cond.broadcast(self.io);
        self.pong_condition.broadcast(self.io);
        if (self.exit_signal) |signal| {
            signal.signal(self.io, .close_requested, null);
        }
        self.mutex.unlock(self.io);

        self.closeWaiters();

        // A failed connection already emitted closed_cb from failTerminally,
        // while a never-started/never-established connection has never been
        // open and therefore has no close event to report.
        if (previous_status == .connected or previous_status == .reconnecting) {
            if (self.options.callbacks.closed_cb) |cb| {
                callback = cb;
            }
        }
    }

    pub fn getStatus(self: *Self) ConnectionStatus {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.status;
    }

    pub fn isConnected(self: *Self) bool {
        return self.getStatus() == .connected;
    }

    pub fn isConnecting(self: *Self) bool {
        const status = self.getStatus();
        return status == .connecting or status == .reconnecting;
    }

    /// Force a reconnection to the NATS server
    /// This allows users to manually trigger reconnection for scenarios like:
    /// - Refreshing authentication credentials
    /// - Rebalancing client connections
    /// - Testing reconnection behavior
    /// Returns error if reconnection cannot be initiated
    /// Replace the in-memory credentials (`user_creds_content`) the NEXT handshake
    /// reads — a renewed JWT, same seed. Under the connection mutex, which every
    /// handshake holds, so a reconnect in flight sees the old bytes or the new ones,
    /// never half of each. The caller owns `content` and keeps it alive; the previous
    /// bytes may be freed once this returns. The current connection is not touched:
    /// the server ends it when its JWT expires, and the reconnect presents the new one.
    pub fn setCredsContent(self: *Self, content: []const u8) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        self.options.user_creds_content = content;
    }

    pub fn reconnect(self: *Self) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        // Check if reconnection is allowed
        if (!self.options.reconnect.allow_reconnect) {
            log.warn("Manual reconnect requested but reconnection is disabled", .{});
            return ConnectionError.ReconnectDisabled;
        }

        // Check current status
        switch (self.status) {
            .reconnecting => {
                log.info("Already reconnecting, ignoring manual reconnect request", .{});
                return ConnectionError.AlreadyReconnecting;
            },
            .initialized, .closed, .connection_failed => {
                log.warn("Cannot reconnect: connection is closed", .{});
                return ConnectionError.ConnectionClosed;
            },
            .connecting => {
                log.warn("Cannot reconnect: initial connection not yet established", .{});
                return ConnectionError.NotConnected;
            },
            .connected => {
                // OK to proceed
            },
        }

        log.info("Manual reconnection requested", .{});

        // Signal the current connection's exit signal; if it is already gone,
        // the connection is being torn down and a reconnect is underway anyway.
        if (self.exit_signal) |sig| {
            sig.signal(self.io, .reconnect_requested, null);
        }
    }

    /// Publishes data on a subject.
    pub fn publish(self: *Self, subject: []const u8, data: []const u8) !void {
        try validation.validateSubject(subject);

        var msg = Message{
            .subject = subject,
            .data = data,
            .pool = null,
            .arena = undefined, // we don't need a fully constructed arena for this
        };
        return self.publishMsgInternal(&msg, null);
    }

    /// Publishes a message on a subject.
    pub fn publishMsg(self: *Self, msg: *Message) !void {
        try validation.validateSubject(msg.subject);
        return self.publishMsgInternal(msg, null);
    }

    /// Publishes data on a subject, with a reply subject.
    pub fn publishRequest(self: *Self, subject: []const u8, reply: []const u8, data: []const u8) !void {
        try validation.validateSubject(subject);
        try validation.validateSubject(reply);

        var msg = Message{
            .subject = subject,
            .reply = reply,
            .data = data,
            .pool = null,
            .arena = undefined, // we don't need a fully constructed arena for this
        };
        return self.publishMsgInternal(&msg, null);
    }

    /// Publishes a message on a subject, with a reply subject.
    pub fn publishRequestMsg(self: *Self, msg: *Message, reply: []const u8) !void {
        try validation.validateSubject(msg.subject);
        try validation.validateSubject(reply);
        return self.publishMsgInternal(msg, reply);
    }

    fn publishMsgInternal(self: *Self, msg: *Message, reply_override: ?[]const u8) !void {
        // Validate the effective reply at the shared boundary, before any
        // header encoding, queue admission or protocol bytes are appended.
        if (reply_override orelse msg.reply) |reply| try validation.validateSubject(reply);
        var frame_size: usize = 0;
        while (true) {
            return self.publishMsgAttempt(msg, reply_override, &frame_size) catch |err| switch (err) {
                error.NoSpace => {
                    // The live write buffer is over its high-water mark.
                    // Wait for the flusher outside of Connection.mutex, so
                    // reconnect and close can always proceed (both wake the
                    // waiters), then retry with the connection state
                    // re-checked (it may route to the pending buffer now).
                    // The failed attempt reported the exact frame size, so
                    // the wait cannot return before the frame actually fits.
                    self.write_buffer.queue.waitForSpace(frame_size) catch |wait_err| switch (wait_err) {
                        error.Closed => return ConnectionError.ConnectionClosed,
                        error.Canceled => |e| return e,
                    };
                    continue;
                },
                else => |other| return other,
            };
        }
    }

    fn publishMsgAttempt(self: *Self, msg: *Message, reply_override: ?[]const u8, frame_size: *usize) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        switch (self.drain_state.load(.acquire)) {
            .draining_pubs, .drain_complete => return error.DrainInProgress,
            else => {},
        }

        const allocator = self.scratch.allocator();
        defer self.resetScratch();

        var headers_buffer: std.Io.Writer.Allocating = .init(allocator);
        defer headers_buffer.deinit();

        try msg.encodeHeaders(&headers_buffer.writer);
        const headers = headers_buffer.written();
        const headers_len = headers.len;

        const total_payload = headers_len + msg.data.len;

        if (self.server_info.max_payload > 0 and total_payload > @as(usize, @intCast(self.server_info.max_payload))) {
            return PublishError.MaxPayload;
        }

        const reply_to_use = reply_override orelse msg.reply;

        // Build control line + headers (without copying msg.data)
        const control_buf = try allocator.alloc(u8, MAX_CONTROL_LINE_SIZE + headers_len);
        defer allocator.free(control_buf);

        var buffer_writer = std.Io.Writer.fixed(control_buf);

        if (headers_len > 0) {
            // HPUB <subject> [reply] <headers_len> <total_len>\r\n<headers>
            if (reply_to_use) |reply| {
                try buffer_writer.print("HPUB {s} {s} {d} {d}\r\n", .{ msg.subject, reply, headers_len, total_payload });
            } else {
                try buffer_writer.print("HPUB {s} {d} {d}\r\n", .{ msg.subject, headers_len, total_payload });
            }
            try buffer_writer.writeAll(headers);
        } else {
            // PUB <subject> [reply] <size>\r\n
            if (reply_to_use) |reply| {
                try buffer_writer.print("PUB {s} {s} {d}\r\n", .{ msg.subject, reply, msg.data.len });
            } else {
                try buffer_writer.print("PUB {s} {d}\r\n", .{ msg.subject, msg.data.len });
            }
        }

        // Allow publishes when connected or reconnecting (buffered).
        // Reject when not usable for sending.
        switch (self.status) {
            .connected, .reconnecting => {},
            else => {
                return ConnectionError.ConnectionClosed;
            },
        }

        // Append control+headers, data, and trailer without copying msg.data
        const slices = &[_][]const u8{ buffer_writer.buffered(), msg.data, "\r\n" };
        frame_size.* = buffer_writer.buffered().len + msg.data.len + 2;

        // Published messages go to pending_buffer during reconnection, otherwise write_buffer
        if (self.status == .reconnecting and self.options.reconnect.allow_reconnect) {
            try self.pending_buffer.appendMany(slices);
        } else {
            try self.write_buffer.appendMany(slices);
        }

        if (reply_to_use) |reply| {
            log.debug("Published message to {s} with reply {s}", .{ msg.subject, reply });
        } else {
            log.debug("Published message to {s}", .{msg.subject});
        }
    }

    /// Register a freshly created subscription with the connection and tell the
    /// server about it.
    ///
    /// The connection's reference is taken last, once every fallible step has
    /// succeeded. Any failure therefore leaves the subscription at the single
    /// reference its creator holds, so the caller's `errdefer sub.release()`
    /// destroys it - no unwind bookkeeping is needed at the call sites.
    fn registerSubscription(self: *Self, sub: *Subscription) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        if (self.status != .connected) {
            return ConnectionError.ConnectionClosed;
        }
        if (self.drain_state.load(.acquire) != .not_draining) return error.DrainInProgress;

        try self.subs_mutex.lock(self.io);
        defer self.subs_mutex.unlock(self.io);

        try self.subscriptions.put(sub.sid, sub);
        errdefer _ = self.subscriptions.remove(sub.sid);

        // Send SUB command via buffer
        const allocator = self.scratch.allocator();
        defer self.resetScratch();

        var buffer: std.Io.Writer.Allocating = .init(allocator);
        defer buffer.deinit();
        if (sub.queue) |group| {
            try buffer.writer.print("SUB {s} {s} {d}\r\n", .{ sub.subject, group, sub.sid });
        } else {
            try buffer.writer.print("SUB {s} {d}\r\n", .{ sub.subject, sub.sid });
        }
        try self.write_buffer.appendUnmetered(buffer.written());

        // Past the last failure point: the table now owns a reference.
        sub.retain();
    }

    /// Undo registerSubscription. Safe to call when the subscription was
    /// already removed - the connection's reference is dropped at most once.
    fn unregisterSubscription(self: *Self, sub: *Subscription) void {
        {
            self.subs_mutex.lockUncancelable(self.io);
            defer self.subs_mutex.unlock(self.io);

            if (!self.subscriptions.remove(sub.sid)) return;
        }

        sub.release();
    }

    pub fn subscribe(self: *Self, subject: []const u8, comptime handlerFn: anytype, args: anytype) !*Subscription {
        try validation.validateSubject(subject);

        // Subscription.create takes ownership of the handler on every path,
        // so registering cleanup for it here would free it twice.
        const handler = try subscription_mod.createMsgHandler(self.allocator, handlerFn, args);

        const sid = self.next_sid.fetchAdd(1, .monotonic);
        const sub = try Subscription.create(self, sid, subject, null, handler);
        errdefer sub.release();

        try self.registerSubscription(sub);
        // A registered subscription whose handler never starts would keep
        // accumulating messages that nobody can consume or unsubscribe.
        errdefer self.unregisterSubscription(sub);
        try sub.startHandler();

        log.debug("Subscribed to {s} with sid {d} (async)", .{ sub.subject, sub.sid });
        return sub;
    }

    /// Subscribe to a subject, the code is responsible for handling the fetching
    pub fn subscribeSync(self: *Self, subject: []const u8) !*Subscription {
        try validation.validateSubject(subject);

        const sid = self.next_sid.fetchAdd(1, .monotonic);
        const sub = try Subscription.create(self, sid, subject, null, null);
        errdefer sub.release();

        try self.registerSubscription(sub);

        log.debug("Subscribed to {s} with sid {d} (sync)", .{ sub.subject, sub.sid });
        return sub;
    }

    pub fn queueSubscribe(self: *Self, subject: []const u8, queue: []const u8, comptime handlerFn: anytype, args: anytype) !*Subscription {
        try validation.validateSubject(subject);
        try validation.validateQueueName(queue);

        // Subscription.create takes ownership of the handler on every path,
        // so registering cleanup for it here would free it twice.
        const handler = try subscription_mod.createMsgHandler(self.allocator, handlerFn, args);

        const sid = self.next_sid.fetchAdd(1, .monotonic);
        const sub = try Subscription.create(self, sid, subject, queue, handler);
        errdefer sub.release();

        try self.registerSubscription(sub);
        // A registered subscription whose handler never starts would keep
        // accumulating messages that nobody can consume or unsubscribe.
        errdefer self.unregisterSubscription(sub);
        try sub.startHandler();

        log.debug("Subscribed to {s} with queue group '{s}' and sid {d} (async)", .{ sub.subject, queue, sub.sid });
        return sub;
    }

    /// Subscribe to a subject, the code is responsible for handling the fetching
    pub fn queueSubscribeSync(self: *Self, subject: []const u8, queue: []const u8) !*Subscription {
        try validation.validateSubject(subject);
        try validation.validateQueueName(queue);

        const sid = self.next_sid.fetchAdd(1, .monotonic);
        const sub = try Subscription.create(self, sid, subject, queue, null);
        errdefer sub.release();

        try self.registerSubscription(sub);

        log.debug("Subscribed to {s} with queue group '{s}' and sid {d} (sync)", .{ sub.subject, queue, sub.sid });
        return sub;
    }

    pub fn unsubscribeInternal(self: *Self, sid: u64, max: ?u64) !void {
        var buffer: [256]u8 = undefined;
        var writer = std.Io.Writer.fixed(&buffer);

        if (max) |m| {
            writer.print("UNSUB {d} {d}\r\n", .{ sid, m }) catch unreachable; // Will always fit
        } else {
            writer.print("UNSUB {d}\r\n", .{sid}) catch unreachable; // Will always fit
        }

        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        // Route like publishes: while reconnecting the command goes to
        // pending_buffer so it survives the connection switch (the live
        // write buffer is per-connection) and is applied after the
        // restored subscriptions.
        if (self.status == .reconnecting and self.options.reconnect.allow_reconnect) {
            try self.pending_buffer.append(writer.buffered());
        } else {
            try self.write_buffer.appendUnmetered(writer.buffered());
        }
    }

    pub fn unsubscribe(self: *Self, sub: *Subscription) void {
        // Detach from the table first. If it was already detached there is
        // nothing to send and no reference left to drop.
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            self.subs_mutex.lockUncancelable(self.io);
            defer self.subs_mutex.unlock(self.io);

            if (!self.subscriptions.remove(sub.sid)) {
                // Nothing to do, already unsubscribed
                return;
            }
        }

        // Try to send UNSUB command. Even if it fails internally,
        // processMsg will keep sending UNSUB commands once
        // it receives a message with unknown sid.
        self.unsubscribeInternal(sub.sid, null) catch |err| switch (err) {
            // This is a void-returning cleanup path; re-arm the cancelation so the
            // caller's next cancelation point still observes it.
            error.Canceled => self.io.recancel(),

            // Expected during shutdown, and not a failure: UNSUB on a closed socket
            // cannot succeed and does not need to — the server drops every subscription
            // when the connection goes. Reported at error level, this printed once per
            // subscription on every clean exit ("Failed to send UNSUB for sid 1:
            // error.Closed", three times for a bridge with three subscribers), *after*
            // the connection had already been logged as closed. An expected condition
            // logged as an error trains operators to ignore the level.
            error.Closed => log.debug(
                "connection already closed; UNSUB for sid {d} not sent (the server drops it anyway)",
                .{sub.sid},
            ),

            else => log.err("Failed to send UNSUB for sid {d}: {}", .{ sub.sid, err }),
        };

        log.debug("Unsubscribed from {s} with sid {d}", .{ sub.subject, sub.sid });

        // Release connection's reference to the subscription
        sub.release();
    }

    /// Remove subscription from connection's subscription table
    /// This does not send UNSUB to server - that should be done separately
    pub fn removeSubscriptionInternal(self: *Self, sid: u64) void {
        // Detach under the lock, act outside it - the same shape as
        // unregisterSubscription. Releasing the last reference destroys the
        // subscription, which joins its handler task; that task can itself be
        // waiting on subs_mutex, so the release must not run under it.
        const sub = blk: {
            self.subs_mutex.lockUncancelable(self.io);
            defer self.subs_mutex.unlock(self.io);

            const entry = self.subscriptions.fetchRemove(sid) orelse return;
            break :blk entry.value;
        };

        log.debug("Removed subscription {d} ({s}) from connection", .{ sid, sub.subject });
        sub.closeFromConnection();
        // Release connection's reference to the subscription
        sub.release();
    }

    pub fn flush(self: *Self) !void {
        const deadline = io_util.deadline(self.io, self.options.timeout);
        return io_util.runWithDeadline(self.io, deadline, flushInternal, .{ self, deadline }, io_util.discardVoid, false);
    }

    fn flushInternal(self: *Self, deadline: Io.Timeout) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        while (self.status != .connected) {
            if (self.status == .initialized or self.status == .closed or self.status == .connection_failed) {
                log.debug("Flush skipped, no longer connected", .{});
                return error.ConnectionClosed;
            }
            try self.status_cond.wait(self.io, &self.mutex);
        }

        const our_ping_id = try self.sendPing(false);

        log.debug("Sent PING with ping_id={}, waiting for PONG", .{our_ping_id});

        while (self.incoming_pongs < our_ping_id) {
            if (self.status != .connected) {
                log.debug("Flush interrupted, no longer connected", .{});
                return ConnectionError.ConnectionClosed;
            }

            if (io_util.expired(self.io, deadline)) {
                log.warn("Flush timeout waiting for PONG", .{});
                return ConnectionError.Timeout;
            }

            self.pong_condition.waitTimeout(self.io, &self.mutex, deadline) catch |err| switch (err) {
                error.Canceled => |e| return e,
                error.Timeout => {}, // Continue loop to check conditions
            };
        }

        log.debug("Flush completed, received PONG for ping_id={}", .{our_ping_id});
    }

    pub fn request(self: *Self, subject: []const u8, data: []const u8, timeout: Io.Timeout) !*Message {
        var msg = Message{
            .subject = subject,
            .data = data,
            .pool = null,
            .arena = undefined,
        };
        return self.requestMsg(&msg, timeout);
    }

    /// A fresh inbox subject under this connection's prefix:
    /// `<inbox_prefix>.<22-char-nuid>`. Every inbox this library generates goes
    /// through here, so a narrowed prefix covers replies, KV watchers,
    /// object-store reads and pull consumers alike. The caller owns the result.
    pub fn newInbox(self: *Self, allocator: Allocator) ![]u8 {
        return inbox.newInboxWithPrefix(allocator, self.options.inbox_prefix);
    }

    /// The budget includes reply-mux setup, write admission and response wait.
    pub fn requestMsg(self: *Self, msg: *Message, timeout: Io.Timeout) !*Message {
        const deadline = io_util.deadline(self.io, timeout);
        return io_util.runWithDeadline(self.io, deadline, requestMsgInternal, .{ self, msg, deadline }, discardReply, false);
    }

    fn discardReply(_: Io, result: anyerror!*Message) void {
        if (result) |msg| msg.deinit() else |_| {}
    }

    fn discardReplies(_: Io, result: anyerror!MessageList) void {
        var messages = result catch return;
        while (messages.pop()) |msg| msg.deinit();
    }

    fn requestMsgInternal(self: *Self, msg: *Message, timeout: Io.Timeout) !*Message {
        if (self.options.trace) {
            log.debug("Sending request message to {s} with timeout {any}", .{ msg.subject, timeout });
        }

        // Ensure response system is initialized (without mutex held)
        try self.response_manager.ensureInitialized(self);

        // Create request handle
        const handle = try self.response_manager.createRequest(msg.subject);
        defer self.response_manager.cleanupRequest(handle);

        // Get reply subject for the request (like C library)
        const reply_subject = try self.response_manager.getReplySubject(self.allocator, handle);
        defer self.allocator.free(reply_subject);

        // Publish the request message
        try self.publishRequestMsg(msg, reply_subject);

        // Wait for response
        const reply_msg = try self.response_manager.waitForResponse(handle, timeout);

        // Check for "no responders" like C library
        if (reply_msg.isNoResponders()) {
            reply_msg.deinit();
            return ConnectionError.NoResponders;
        }

        return reply_msg;
    }

    pub const RequestManyOptions = ResponseManager.WaitForMultiResponseOptions;

    pub fn requestMany(self: *Self, subject: []const u8, data: []const u8, timeout: Io.Timeout, options: RequestManyOptions) !MessageList {
        var msg = Message{
            .subject = subject,
            .data = data,
            .pool = null,
            .arena = undefined,
        };
        return self.requestManyMsg(&msg, timeout, options);
    }

    pub fn requestManyMsg(self: *Self, msg: *Message, timeout: Io.Timeout, options: RequestManyOptions) !MessageList {
        const deadline = io_util.deadline(self.io, timeout);
        // Unlike a single reply, a multi-response receive returns its already
        // collected partial batch at expiry, including a timer/cancel race.
        return io_util.runWithDeadline(self.io, deadline, requestManyMsgInternal, .{ self, msg, deadline, options }, discardReplies, true);
    }

    fn requestManyMsgInternal(self: *Self, msg: *Message, timeout: Io.Timeout, options: RequestManyOptions) !MessageList {
        if (self.options.trace) {
            log.debug("Sending request-many message to {s} with timeout {any}", .{ msg.subject, timeout });
        }

        // Ensure response system is initialized (without mutex held)
        try self.response_manager.ensureInitialized(self);

        // Create multi-request handle
        const handle = try self.response_manager.createMultiRequest();
        defer self.response_manager.cleanupRequest(handle);

        // Get reply subject for the request
        const reply_subject = try self.response_manager.getReplySubject(self.allocator, handle);
        defer self.allocator.free(reply_subject);

        // Publish the request message
        try self.publishRequestMsg(msg, reply_subject);

        // Wait for multiple responses
        const messages = try self.response_manager.waitForMultiResponse(handle, timeout, options);

        if (self.options.trace) {
            log.debug("Received {} responses for request-many to {s}", .{ messages.len, msg.subject });
        }

        return messages;
    }

    /// Group task wrapper: `Io.Group` task return types must coerce to
    /// `Cancelable!void`, so any other error is logged here.
    fn managerTask(self: *Self) Io.Cancelable!void {
        self.managerLoop() catch |err| {
            if (err == error.Canceled) return error.Canceled;
            log.err("Manager loop failed: {}", .{err});
            // All ordinary give-up paths transition explicitly in
            // managerLoop. This catches unexpected manager failures so they
            // receive the same wakeup and callback semantics.
            self.failTerminally(true);
        };
    }

    fn managerLoop(self: *Self) anyerror!void {
        log.debug("Manager loop started", .{});
        defer log.debug("Manager loop exited", .{});

        var attempts: u32 = 0;

        // Number of explicitly configured servers; the pool itself shrinks
        // as servers exceed max_reconnect, so the initial-connect iteration
        // must not compare against the live size.
        const initial_pool_size = blk: {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            break :blk self.server_pool.getSize();
        };

        while (true) {
            var conn_err: ?anyerror = null;
            self.runConnection(&attempts) catch |err| {
                if (err == error.Canceled) {
                    return err;
                }
                if (err == error.ShouldClose) {
                    // Deliberate give-up (e.g. repeated auth failures):
                    // terminal, the disconnected callback already fired
                    // when reconnection started.
                    self.failTerminally(false);
                    return;
                }
                conn_err = err;
            };

            const pool_exhausted = if (conn_err) |err| err == error.NoServerAvailable else false;

            var callback: @TypeOf(self.options.callbacks.disconnected_cb) = null;
            var initial_connect_failed = false;
            var drain_interrupted = false;

            {
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);

                if (conn_err) |err| {
                    log.info("Connection failed: {}", .{err});
                } else {
                    // Debug for the same reason as close(): no error means this end hung
                    // up on purpose. An unexpected server-side EOF lands here too, but
                    // the reconnect path announces itself immediately after at warn.
                    log.debug("Disconnected", .{});
                }

                // close() claims the terminal state before canceling the
                // manager. Never let a concurrently finishing connection
                // attempt resurrect it as reconnecting.
                if (self.status == .closed or self.status == .connection_failed) {
                    return;
                }

                drain_interrupted = self.isDraining();
                if (self.status == .connecting) {
                    // Initial connection: try each configured server once
                    // (selectNextServer rotates through the pool), then
                    // report the failure through connect(). No callbacks
                    // fire here; the connection was never established.
                    attempts += 1;
                    if (pool_exhausted or attempts >= initial_pool_size) {
                        initial_connect_failed = true;
                    } else {
                        continue;
                    }
                } else if (pool_exhausted or !self.options.reconnect.allow_reconnect or drain_interrupted) {
                    // Terminal; handled outside the mutex below.
                } else {
                    // The disconnected callback fires only when an
                    // established connection is lost, not after every
                    // failed reconnection attempt.
                    const was_established = self.status == .connected;

                    self.status = .reconnecting;
                    self.status_cond.broadcast(self.io);

                    // Discard whatever was buffered for the dead socket. This
                    // also wakes publishers blocked in waitForSpace, so they
                    // re-check the status and reroute into pending_buffer
                    // instead of waiting out the whole reconnect. The reader
                    // and flusher tasks are already joined at this point.
                    self.write_buffer.reset();

                    if (was_established) {
                        if (self.options.callbacks.disconnected_cb) |cb| {
                            callback = cb;
                        }
                    }
                }
            }

            if (drain_interrupted) {
                self.failTerminally(true);
                return;
            }
            self.finishSubscriptionDrains(true);

            if (initial_connect_failed) {
                self.failTerminally(false);
                return;
            }

            if (pool_exhausted) {
                // Every server exceeded max_reconnect and was removed from
                // the pool. If exhaustion happened immediately after an
                // established connection was lost, this is also the first
                // opportunity to report the disconnect; failTerminally
                // suppresses it when reconnecting already reported it.
                log.warn("No servers left to reconnect to, giving up", .{});
                self.failTerminally(true);
                return;
            }
            if (!self.options.reconnect.allow_reconnect) {
                // Fresh connection loss with reconnection disabled: report
                // both the disconnect and the final closed state.
                log.info("Reconnection is disabled, closing connection", .{});
                self.failTerminally(true);
                return;
            }

            if (callback) |cb| cb(self);

            // A callback may close the connection. Do not enter a reconnect
            // delay (or make another attempt) after it returns.
            const status = self.getStatus();
            if (status == .closed or status == .connection_failed) return;

            // Wait before the next attempt; the first retry after losing an
            // established connection is immediate.
            attempts += 1;
            if (attempts > 1) {
                const delay = self.calculateReconnectDelay(attempts - 1);
                log.debug("Waiting {f} before reconnection attempt {}", .{ delay, attempts });
                if (!try self.waitForReconnectDelay(delay)) return;
            }
        }
    }

    /// Take the connection to the terminal connection_failed state: no
    /// further reconnection attempts will be made. Closes the buffers so
    /// blocked publishers and drain waiters wake up, and fires the
    /// disconnected (optionally) and closed callbacks, unless the user
    /// already closed the connection.
    fn failTerminally(self: *Self, fire_disconnected: bool) void {
        var disconnected_cb: @TypeOf(self.options.callbacks.disconnected_cb) = null;
        var closed_cb: @TypeOf(self.options.callbacks.closed_cb) = null;

        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            if (self.status == .closed or self.status == .connection_failed) return;

            const was_connected = self.status == .connected;
            const had_established_connection = was_connected or self.status == .reconnecting;

            self.status = .connection_failed;
            self.status_cond.broadcast(self.io);
            self.handshake_cond.broadcast(self.io);
            self.pong_condition.broadcast(self.io);

            if (fire_disconnected and was_connected) {
                disconnected_cb = self.options.callbacks.disconnected_cb;
            }
            if (had_established_connection) {
                closed_cb = self.options.callbacks.closed_cb;
            }
        }

        self.closeWaiters();

        if (disconnected_cb) |cb| cb(self);
        if (closed_cb) |cb| cb(self);
    }

    /// Permanently stop every operation that can outlive the connection.
    /// Each component's close operation is idempotent, so explicit close and
    /// terminal manager failure may safely race to call this.
    fn closeWaiters(self: *Self) void {
        self.pending_buffer.close();
        self.write_buffer.close();
        self.response_manager.close();
        self.drain_completion.set(self.io);

        self.subs_mutex.lockUncancelable(self.io);
        defer self.subs_mutex.unlock(self.io);
        var iter = self.subscriptions.valueIterator();
        while (iter.next()) |sub_ptr| {
            sub_ptr.*.closeFromConnection();
        }
    }

    fn selectNextServer(self: *Self) !*Server {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        if (self.status == .closed or self.status == .connection_failed) {
            return error.ConnectionClosed;
        }

        const server = try self.server_pool.getNextServer(self.options.reconnect.max_reconnect, self.current_server) orelse return error.NoServerAvailable;
        server.reconnects += 1;
        self.current_server = server;
        return server;
    }

    fn establishConnection(self: *Self, server: *Server) !net.Stream {
        log.debug("Connecting to server: {s}:{d} ({d} retries)", .{ server.parsed_url.host, server.parsed_url.port, server.reconnects });
        const stream = try net_util.tcpConnectToHost(self.io, server.parsed_url.host, server.parsed_url.port);
        errdefer stream.close(self.io);

        try net_util.setKeepAlive(stream.socket, true);
        try net_util.setNoDelay(stream.socket, true);

        if (self.options.trace) {
            log.debug("Connected, starting handshake...", .{});
        }

        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        if (self.status == .closed or self.status == .connection_failed) {
            return error.ConnectionClosed;
        }
        std.debug.assert(self.status == .connecting or self.status == .reconnecting);

        // Setup connection state. The reconnect counter is deliberately not
        // reset here: a server that accepts TCP but fails the NATS handshake
        // must still count against max_reconnect (the counter is reset after
        // a successful handshake).
        server.did_connect = true;

        // Reset parser for clean state
        self.parser.reset();

        // Discard whatever the previous connection left unsent: the head may
        // even be the tail of a partially written frame (the flusher consumes
        // byte-wise), so replaying it would corrupt the new protocol stream,
        // and any stale complete frames would precede our CONNECT. Dropping
        // unflushed frames on connection loss matches the at-most-once
        // semantics of the official clients. Publishes made while
        // reconnecting are preserved separately in pending_buffer.
        self.write_buffer.reset();

        // Reset ping/pong counters for fresh connection
        self.outgoing_pings = 0;
        self.incoming_pongs = 0;
        self.pings_out.store(0, .monotonic);
        self.ping_time = io_util.now(self.io);

        // Initialize handshake state
        self.handshake_state = .waiting_for_info;
        self.handshake_error = null;
        self.handshake_cond.broadcast(self.io);

        return stream;
    }

    fn discardStream(io: Io, result: anyerror!net.Stream) void {
        if (result) |stream| stream.close(io) else |_| {}
    }

    fn runConnection(self: *Self, attempts: *u32) !void {
        const deadline = io_util.deadline(self.io, self.options.timeout);
        const server = try self.selectNextServer();

        // The pool-wide TLS decision from connect()/addServer(). Sticky:
        // servers discovered through INFO connect_urls use TLS too.
        const tls_opts: ?TlsOptions = blk: {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            break :blk self.resolved_tls;
        };

        // Outlives the reader and flusher tasks: the defers below join
        // them before this frame ends, like exit_signal.
        var tls_rt_storage: TlsRuntime = undefined;
        var tls_rt: ?*TlsRuntime = null;
        if (tls_opts) |opts| {
            if (!build_options.use_tls) return error.TlsNotConfigured;
            if (self.tls_buffers.len == 0) {
                self.tls_buffers = try self.allocator.alloc(u8, TlsRuntime.buffers_size);
            }
            const host = opts.server_name orelse server.parsed_url.host;
            tls_rt_storage = TlsRuntime.init(self.io, opts, host, self.tls_buffers);
            tls_rt = &tls_rt_storage;
        }

        var stream = try io_util.runWithDeadline(self.io, deadline, establishConnection, .{ self, server }, discardStream, false);
        defer stream.close(self.io);

        var exit_signal: ExitSignal = .{};

        // The flusher parks on this until the transport can carry protocol
        // bytes: immediately for plaintext, after the TLS handshake (run by
        // the reader task) otherwise. This is what keeps the CONNECT queued
        // by processInfo from ever being written to an unencrypted socket.
        var transport_ready: xsync.Event = .init;
        if (tls_rt == null) transport_ready.set(self.io);

        {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            if (self.status == .closed or self.status == .connection_failed) {
                return error.ConnectionClosed;
            }
            self.exit_signal = &exit_signal;
            self.tls_rt = tls_rt;
        }
        defer {
            // Runs after both tasks below are joined, so nothing can signal
            // through a stale pointer.
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            self.exit_signal = null;
            self.tls_rt = null;
        }

        var reader_task = try self.io.concurrent(readerLoop, .{ self, &stream, tls_rt, &transport_ready, &exit_signal });
        defer reader_task.cancel(self.io);

        var flusher_task = try self.io.concurrent(flusherLoop, .{ self, &stream, tls_rt, &transport_ready, &exit_signal });
        defer flusher_task.cancel(self.io);

        var was_reconnect = false;

        try self.mutex.lock(self.io);
        self.waitForHandshakeCompletion(deadline) catch |err| {
            // Track authentication errors per server: a server that rejects
            // the same credentials twice in a row will keep rejecting them,
            // so stop burning reconnect attempts on it (nats.go behavior).
            if (isAuthError(err)) {
                if (server.last_auth_error) |last| {
                    if (last == err) {
                        // Remember WHY before giving up: a caller that later finds the
                        // connection closed can name the cause ("authentication
                        // expired — re-enroll") instead of a generic ConnectionClosed.
                        self.final_auth_error = err;
                        self.mutex.unlock(self.io);
                        log.err("Same authentication error twice from {s}, giving up: {}", .{ server.key, err });
                        return error.ShouldClose;
                    }
                }
                server.last_auth_error = err;
            }
            self.mutex.unlock(self.io);
            return err;
        };
        server.last_auth_error = null;
        server.reconnects = 0;
        if (self.status == .reconnecting) {
            was_reconnect = true;
        }
        self.mutex.unlock(self.io);

        // Restore subscriptions while the status is still not `connected`:
        // publishes keep going to pending_buffer, so the server sees our
        // interest (including the request/reply inbox) before any buffered
        // publish. Only then move the pending commands into the live buffer
        // and flip the status - atomically with respect to publishers, so a
        // new publish can never overtake a buffered one.
        try self.resendSubscriptions();

        {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            if (self.status == .closed or self.status == .connection_failed) {
                return error.ConnectionClosed;
            }
            try self.pending_buffer.moveToBuffer(&self.write_buffer);
            self.connected_once = true;
            self.status = .connected;
            self.status_cond.broadcast(self.io);
        }

        attempts.* = 0;

        // A caller-initiated connect is not an event; a RE-connect after a drop is,
        // and the reconnect machinery announces that at warn on its own.
        log.debug("Connected successfully to {s}", .{server.key});

        // Invoke reconnected callback last, so it observes a connection with
        // subscriptions restored and buffered publishes already queued ahead
        // of anything it sends (the flusher writes them out asynchronously).
        if (was_reconnect) {
            _ = self.reconnect_epoch.fetchAdd(1, .release);
            if (self.options.callbacks.reconnected_cb) |cb| {
                cb(self);
            }
        }

        // Wait for the connection to end, waking up on the keep-alive
        // interval to send PINGs. The manager task is otherwise idle while
        // the connection is up, so it doubles as the heartbeat timer; this
        // is the only path that sends keep-alive PINGs, so an idle or
        // half-open connection is detected even when nothing is received.
        if (self.options.ping_interval.nanoseconds == 0) {
            try exit_signal.event.wait(self.io);
        } else {
            while (true) {
                exit_signal.event.waitTimeout(self.io, .{ .duration = .{ .raw = self.options.ping_interval, .clock = .awake } }) catch |err| switch (err) {
                    error.Timeout => {
                        try self.checkAndSendPing();
                        continue;
                    },
                    error.Canceled => |e| return e,
                };
                break;
            }
        }

        switch (exit_signal.reason.load(.acquire)) {
            .none => unreachable, // the event is only set by signal()
            .reader_done => {
                if (exit_signal.err) |err| {
                    log.err("Error in reader loop: {}", .{err});
                    return err;
                }
                return;
            },
            .flusher_done => {
                if (exit_signal.err) |err| {
                    log.err("Error in flusher loop: {}", .{err});
                    return err;
                }
                return;
            },
            .reconnect_requested => {
                log.info("Reconnect requested", .{});
            },
            .close_requested => {},
        }
    }

    fn readerLoop(self: *Self, stream: *net.Stream, tls_rt: ?*TlsRuntime, ready: *xsync.Event, exit: *ExitSignal) void {
        if (self.runReader(stream, tls_rt, ready)) |_| {
            self.failHandshakeIfWaiting(null);
            exit.signal(self.io, .reader_done, null);
        } else |err| {
            // A cancellation is the teardown itself: the handshake waiter is
            // woken through the status change, not through a fake failure.
            if (err != error.Canceled) self.failHandshakeIfWaiting(err);
            exit.signal(self.io, .reader_done, err);
        }
    }

    /// Wake a connect/reconnect attempt blocked in
    /// waitForHandshakeCompletion when the reader exits before the NATS
    /// handshake finished. Without this the waiter sits out the full
    /// handshake timeout and reports Timeout instead of the real cause
    /// (an EOF from the server, a TLS certificate error, ...).
    fn failHandshakeIfWaiting(self: *Self, err: ?anyerror) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (!self.handshake_state.isWaiting()) return;
        self.handshake_error = err;
        self.handshake_state = .failed;
        self.handshake_cond.broadcast(self.io);
    }

    fn runReader(self: *Self, stream: *net.Stream, tls_rt: ?*TlsRuntime, ready: *xsync.Event) !void {
        log.debug("Reader loop started", .{});
        defer {
            log.debug("Reader loop exited", .{});
        }

        var stack_buffer: [4096]u8 = undefined;
        const buffer: []u8 = if (tls_rt) |rt| rt.read_buffer else &stack_buffer;
        var stream_reader = stream.reader(self.io, buffer);

        if (tls_rt) |rt| {
            if (!rt.opts.handshake_first) {
                // The NATS TLS upgrade happens after the plaintext INFO.
                // Processing it queues CONNECT+PING into the write buffer,
                // where it stays until the flusher is released below - so
                // credentials never touch the socket unencrypted.
                try self.readExpectedInfo(&stream_reader);
            }
            try self.performTlsHandshake(stream, &stream_reader, rt);
            ready.set(self.io);
            try self.runReaderTls(&stream_reader, rt);
        } else {
            try self.runReaderPlain(&stream_reader);
        }
    }

    /// Pre-TLS phase: read exactly one protocol line and require it to be
    /// the server INFO (or an -ERR carrying the failure cause). Like the
    /// official clients, nothing else is interpreted before the TLS
    /// upgrade: the protocol allows nothing else here, and running the
    /// full parser would process commands - a MSG could even be delivered
    /// to a subscription restored across a reconnect - on the unencrypted
    /// socket. Bytes past the line stay buffered for the TLS handshake,
    /// where anything illegitimate fails loudly.
    fn readExpectedInfo(self: *Self, stream_reader: *net.Stream.Reader) !void {
        const reader = &stream_reader.interface;

        const line = reader.takeDelimiterInclusive('\n') catch |err| switch (err) {
            error.EndOfStream => {
                log.debug("Connection closed by server before INFO (EOF)", .{});
                return ConnectionError.ConnectionFailed;
            },
            error.StreamTooLong => {
                log.err("Server INFO line does not fit the read buffer", .{});
                return ConnectionError.NoInfoReceived;
            },
            // The `Io.Reader` interface erases the real error; it is
            // stashed on the stream reader (including cancellation).
            error.ReadFailed => return stream_reader.err.?,
        };

        log.debug("Read {} bytes", .{line.len});
        try self.parser.parse(self, line);

        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        switch (self.handshake_state) {
            // A complete line that was not an INFO.
            .waiting_for_info => return ConnectionError.NoInfoReceived,
            .failed => return self.handshake_error orelse ConnectionError.ConnectionFailed,
            else => return,
        }
    }

    /// Anything received proves the server alive: on a slow link the PONG waits behind the data being read, and a
    /// connection in the middle of a long transfer must not be taken for a stale one.
    fn heardServer(self: *Self) void {
        if (self.pings_out.load(.monotonic) != 0) self.pings_out.store(0, .monotonic);
    }

    fn runReaderPlain(self: *Self, stream_reader: *net.Stream.Reader) !void {
        const reader = &stream_reader.interface;

        while (true) {
            reader.fillMore() catch |err| switch (err) {
                error.EndOfStream => {
                    log.debug("Connection closed by server (EOF)", .{});
                    break;
                },
                // The `Io.Reader` interface erases the real error; it is
                // stashed on the stream reader (including cancellation).
                error.ReadFailed => return stream_reader.err.?,
            };

            const data = reader.buffered();
            if (data.len == 0) continue;

            log.debug("Read {} bytes", .{data.len});
            self.heardServer();
            try self.parser.parse(self, data);
            reader.toss(data.len);
        }
    }

    fn runReaderTls(self: *Self, stream_reader: *net.Stream.Reader, rt: *TlsRuntime) !void {
        const reader = &stream_reader.interface;

        while (true) {
            // Decrypt is pure computation: TLS protocol errors surface
            // here as themselves, while transport errors - including
            // cancellation - only ever come out of fillMore below, where
            // the real error is taken from the stream reader.
            const res = try rt.dec.decrypt(reader.buffered(), rt.cleartext_buffer);
            reader.toss(res.ciphertext_pos);
            rt.forwardKeyUpdateRequest();

            if (res.cleartext.len > 0) {
                log.debug("Read {} decrypted bytes", .{res.cleartext.len});
                self.heardServer();
                try self.parser.parse(self, res.cleartext);
            }
            if (res.closed) {
                log.debug("Connection closed by server (TLS close_notify)", .{});
                break;
            }
            // Complete records may still be buffered; only hit the socket
            // once decrypt stops making progress.
            if (res.ciphertext_pos > 0) continue;

            reader.fillMore() catch |err| switch (err) {
                error.EndOfStream => {
                    // TCP EOF without close_notify. Rude, but routine; the
                    // NATS protocol is self-framing, so a truncation cannot
                    // silently drop protocol data - the parser state simply
                    // ends mid-command, same as a plaintext EOF.
                    log.debug("Connection closed by server (EOF)", .{});
                    break;
                },
                error.ReadFailed => return stream_reader.err.?,
            };
        }
    }

    /// Performs the TLS handshake on the reader task, before the flusher is
    /// released. The resulting cipher is split into two independent
    /// nonblock connections: dec for this reader, enc for the flusher.
    fn performTlsHandshake(self: *Self, stream: *net.Stream, stream_reader: *net.Stream.Reader, rt: *TlsRuntime) !void {
        log.debug("Starting TLS handshake with {s}", .{rt.host});

        // The CA bundle is loaded fresh for every handshake, like
        // credential files, so rotated certificates are picked up across
        // reconnects.
        var bundle: std.crypto.Certificate.Bundle = .empty;
        defer bundle.deinit(self.allocator);
        if (!rt.opts.insecure_skip_verify) {
            const now = Io.Clock.real.now(self.io);
            if (rt.opts.ca_file) |path| {
                try bundle.addCertsFromFilePath(self.allocator, self.io, now, Io.Dir.cwd(), path);
            } else {
                try bundle.rescan(self.allocator, self.io, now);
            }
        }

        // Client certificate for mTLS, also re-read on every handshake.
        // Must outlive hs.run: the handshake options hold a pointer to it.
        var client_auth: ?tls.config.CertKeyPair = null;
        defer if (client_auth) |*auth| auth.deinit(self.allocator);
        if (rt.opts.cert_file) |cert_path| {
            const key_path = rt.opts.key_file.?; // validated in connect()
            client_auth = try tls.config.CertKeyPair.fromFilePath(self.allocator, self.io, Io.Dir.cwd(), cert_path, key_path);
        }

        // The RNG lives on rt, not this frame: with TLS 1.2 the cipher
        // keeps the Random - and its pointer to the IoSource - for record
        // IV generation long after this function returns.
        var hs = tls.nonblock.Client.init(.{
            .host = rt.host,
            .root_ca = bundle,
            .cipher_suites = switch (rt.opts.cipher_suites) {
                .default => tls.config.cipher_suites.all,
                .secure => tls.config.cipher_suites.secure,
                .tls13 => tls.config.cipher_suites.tls13,
            },
            .insecure_skip_verify = rt.opts.insecure_skip_verify,
            .auth = if (client_auth) |*auth| auth else null,
            .rng = rt.rng.interface(),
            .now = Io.Clock.real.now(self.io),
        });

        const reader = &stream_reader.interface;

        while (true) {
            // hs.run is pure computation: TLS protocol and certificate
            // errors come out of it directly, cancellation never does. The
            // socket writes go through the Io vtable and reads through the
            // stream reader, both reporting their real errors - including
            // cancellation.
            const res = try hs.run(reader.buffered(), rt.cleartext_buffer);
            reader.toss(res.recv_pos);
            if (res.send.len > 0) {
                try net_util.writeAll(self.io, stream.*, res.send);
            }
            if (hs.done()) break;

            // A handshake flight is only parsed once it is complete, so
            // nothing is consumed until the whole flight fits in the
            // buffer. With the buffer full and nothing consumed, reading
            // more cannot make progress; report the oversized flight
            // instead of letting fillMore die on the full buffer.
            if (res.recv_pos == 0 and reader.buffered().len == rt.read_buffer.len) {
                return error.TlsHandshakeFlightTooLarge;
            }

            reader.fillMore() catch |err| switch (err) {
                error.EndOfStream => {
                    log.debug("Connection closed by server during TLS handshake (EOF)", .{});
                    return ConnectionError.ConnectionFailed;
                },
                error.ReadFailed => return stream_reader.err.?,
            };
        }

        const hs_cipher = hs.cipher() orelse return ConnectionError.ConnectionFailed;
        rt.enc = .init(hs_cipher);
        rt.dec = .init(hs_cipher);

        log.debug("TLS handshake with {s} completed", .{rt.host});
    }

    fn flusherLoop(self: *Self, stream: *net.Stream, tls_rt: ?*TlsRuntime, ready: *xsync.Event, exit: *ExitSignal) void {
        if (self.runFlusher(stream, tls_rt, ready)) |_| {
            exit.signal(self.io, .flusher_done, null);
        } else |err| {
            exit.signal(self.io, .flusher_done, err);
        }
    }

    fn runFlusher(self: *Self, stream: *net.Stream, tls_rt: ?*TlsRuntime, ready: *xsync.Event) !void {
        log.debug("Flusher loop started", .{});
        defer {
            log.debug("Flusher loop stopped", .{});
        }

        // Wait until the transport can carry protocol bytes: set upfront
        // for plaintext, set by the reader task after the TLS handshake.
        // Cancellation propagates from the wait on teardown.
        try ready.wait(self.io);

        while (true) {
            try self.flusherIteration(stream, tls_rt);

            if (self.drain_state.load(.acquire) == .draining_pubs) {
                try self.sendDrainPing();
            }
        }
    }

    fn flusherIteration(self: *Self, stream: *net.Stream, tls_rt: ?*TlsRuntime) !void {
        // Park until there is data to write. No periodic ticking is needed:
        // pushes signal the queue, close/reset broadcast it, and the flusher
        // task is canceled on connection teardown. The drain ping is sent
        // directly by startPublicationDrain and lands here as data.
        var slices: [16][]const u8 = undefined;
        const gather = self.write_buffer.gatherReadSlices(&slices, .none) catch |err| switch (err) {
            error.Timeout => unreachable, // .none never times out
            error.Closed => return error.Closed,
            error.Canceled => return error.Canceled,
        };

        if (gather.slices.len == 0) {
            // No data to write
            return;
        }

        if (tls_rt) |rt| {
            return flushTls(self.io, stream.*, rt, gather);
        }

        // Writes go through the Io vtable, which reports the real error
        // directly (including cancellation). Partial writes are fine,
        // whatever was written is consumed from the buffer.
        const bytes_written = try net_util.writeVec(self.io, stream.*, gather.slices);
        try gather.consume(bytes_written);
    }

    fn flushTls(io: Io, stream: net.Stream, rt: *TlsRuntime, gather: anytype) !void {
        // Encrypt straight out of the gathered queue slices; the queue
        // stores bytes in large contiguous chunks, so records fill up
        // without a staging copy (a short record can only occur at a
        // chunk boundary).
        //
        // Encrypt is pure computation (only TLS errors, never
        // cancellation). Once bytes are encrypted the cipher sequence has
        // advanced, so the ciphertext must be fully written or the
        // connection torn down; there is no partial-consume like the
        // plaintext path. A write failure tears the connection down, and
        // dropping bytes that never reached the socket matches the
        // at-most-once semantics of the plaintext path.
        var consumed: usize = 0;
        for (gather.slices) |slice| {
            var pos: usize = 0;
            while (pos < slice.len) {
                const res = try rt.enc.encrypt(slice[pos..], rt.out_buffer);
                std.debug.assert(res.cleartext_pos > 0); // out_buffer always fits one record
                try net_util.writeAll(io, stream, res.ciphertext);
                pos += res.cleartext_pos;
            }
            consumed += slice.len;
        }
        try gather.consume(consumed);
    }

    /// Count a dropped message and report the start of a slow-consumer
    /// episode (once per episode, like nats.go). Called from processMsg
    /// with no locks held and the subscription retained.
    fn handleSlowConsumer(self: *Self, sub: *Subscription) void {
        const total_dropped = sub.dropped_msgs.fetchAdd(1, .monotonic) + 1;
        if (sub.slow_consumer.cmpxchgStrong(false, true, .acq_rel, .acquire) == null) {
            // Arm the in-band error once when a synchronous subscription
            // enters a slow-consumer episode. Further drops in the same
            // episode must not prevent the receiver from draining queued
            // messages; a successful enqueue ends the episode below.
            if (sub.handler == null) {
                sub.sc_error_pending.store(true, .release);
            }
            log.warn("Slow consumer, messages dropped for subscription {d} ({s})", .{ sub.sid, sub.subject });
            if (self.options.callbacks.slow_consumer_cb) |cb| {
                cb(self, sub, total_dropped);
            }
        }
    }

    // Parser callback methods
    pub fn processMsg(self: *Self, message: *Message) !void {
        var owns_message = true;
        defer if (owns_message) message.deinit();

        // Retain subscription while holding lock, then release lock
        try self.subs_mutex.lock(self.io);
        const sub = self.subscriptions.get(message.sid);
        if (sub) |s| {
            s.retain(); // Keep subscription alive
        }
        self.subs_mutex.unlock(self.io);

        if (sub) |s| {
            defer s.release(); // Release when done

            // UNSUB cannot retract deliveries already in flight. Accept them
            // until the PONG for this subscription's drain barrier arrives.
            if (s.connection_closed.load(.acquire) or
                (s.isDraining() and !s.drain_barrier_pending.load(.acquire)))
            {
                log.debug("Dropping message for draining subscription {d}", .{message.sid});
                return;
            }

            // Slow-consumer protection: drop the message when a pending
            // limit is exceeded. Limits are measured on message counts and
            // payload bytes, never on queue storage.
            const msgs_limit = s.pending_msgs_limit.load(.acquire);
            const bytes_limit = s.pending_bytes_limit.load(.acquire);
            if ((msgs_limit > 0 and s.pending_msgs.load(.acquire) >= msgs_limit) or
                (bytes_limit > 0 and s.pending_bytes.load(.acquire) + message.data.len > bytes_limit))
            {
                self.handleSlowConsumer(s);
                return;
            }

            // Increment pending message count and bytes for this subscription
            subscription_mod.incrementPending(s, message.data.len);

            // Log before consuming message (to avoid use-after-free)
            log.debug("Delivering message to subscription {d} ({} bytes)", .{ message.sid, message.data.len });

            // Queue message for subscription (both sync and async use the queue)
            // For async subscriptions, the handler fiber will pick it up
            s.messages.push(message) catch |err| {
                switch (err) {
                    error.Closed => {
                        // Queue is closed; drop gracefully.
                        log.debug("Queue closed for sid {d}; dropping message", .{message.sid});
                        // Undo the pending counters since queue is closed
                        subscription_mod.decrementPending(s, message.data.len);
                        return;
                    },
                    error.Canceled => return error.Canceled,
                    else => {
                        // Real allocation failure: this remains a connection
                        // error (unlike a configured pending-limit drop).
                        log.err("Failed to enqueue message for sid {d}: {}", .{ message.sid, err });
                        subscription_mod.decrementPending(s, message.data.len);
                        return err;
                    },
                }
            };
            owns_message = false;
            // A successful delivery ends a slow-consumer episode.
            s.slow_consumer.store(false, .release);
            if (s.wake_on_message) |peer| peer.messages.wake();
        } else {
            // No sub subscription found, try to send UNSUB command
            self.unsubscribeInternal(message.sid, null) catch |err| {
                if (err == error.Canceled) return err;
                log.err("Failed to send UNSUB for unknown sid {d}: {}", .{ message.sid, err });
            };
        }
    }

    /// Sends CONNECT and PING during handshake (assumes mutex is held)
    fn sendConnectAndPing(self: *Self) !void {
        const allocator = self.scratch.allocator();
        defer self.resetScratch();

        // Build CONNECT message with all options
        var buffer: std.Io.Writer.Allocating = .init(allocator);
        defer buffer.deinit();

        // Calculate effective no_responders: enable if server supports headers
        const no_responders = self.options.no_responders and self.server_info.headers;

        // Get client name from options or use default
        const client_name = self.options.name orelse build_options.name;

        // Determine credentials with the same precedence as the C client:
        // the current server's URL first, then the connection options, then
        // credentials saved from the first explicit URL in the server pool
        // (for implicitly discovered servers). A username without a password
        // is treated as a token.
        var user: ?[]const u8 = null;
        var password: ?[]const u8 = null;
        var auth_token: ?[]const u8 = null;

        if (self.current_server) |server| {
            user = server.parsed_url.username;
            password = server.parsed_url.password;
        }
        if (user != null and password == null) {
            auth_token = user;
            user = null;
        }
        if (user == null and auth_token == null) {
            user = self.options.user;
            password = self.options.password;
            // Dynamic token handler takes precedence over the static token
            auth_token = if (self.options.token_handler) |handler|
                handler()
            else
                self.options.token;

            if (user == null and auth_token == null) {
                user = self.server_pool.default_user;
                password = self.server_pool.default_pwd;
                if (user != null and password == null) {
                    auth_token = user;
                    user = null;
                }
            }
        }

        // JWT and NKey authentication. Credentials files are re-read on
        // every handshake so rotated credentials are picked up across
        // reconnects. With a JWT the public key is omitted from CONNECT;
        // the server takes it from the JWT itself.
        var nkey: ?[]const u8 = null;
        var sig: ?[]const u8 = null;
        var jwt: ?[]const u8 = null;
        var signing_seed: ?[]const u8 = null;

        var creds_content: ?[]u8 = null;
        defer if (creds_content) |content| std.crypto.secureZero(u8, content);

        if (self.options.user_creds) |path| {
            const content = try Io.Dir.cwd().readFileAlloc(self.io, path, allocator, .limited(max_creds_file_size));
            creds_content = content;
            const credentials = try creds_mod.parse(content);
            jwt = credentials.jwt;
            signing_seed = credentials.seed;
        } else if (self.options.user_creds_content) |content| {
            const credentials = try creds_mod.parse(content);
            jwt = credentials.jwt;
            signing_seed = credentials.seed;
        } else if (self.options.user_jwt) |user_jwt| {
            jwt = user_jwt;
            signing_seed = self.options.nkey_seed;
            if (signing_seed == null and self.options.nkey_sign_cb == null) return error.MissingNKeySeed;
        } else if (self.options.nkey_seed) |seed| {
            signing_seed = seed;
        }

        if (self.server_info.nonce) |nonce| {
            var raw_sig: ?[64]u8 = null;
            if (signing_seed) |seed| {
                var seed_kp = try nkeys.SeedKeyPair.fromSeed(seed);
                defer seed_kp.wipe();

                if (jwt == null) {
                    const nkey_buf = try allocator.create([nkeys.public_key_text_len]u8);
                    nkey = seed_kp.publicKeyText(nkey_buf);
                }
                raw_sig = try seed_kp.sign(nonce);
            } else if (self.options.nkey_sign_cb) |sign_cb| {
                if (jwt == null) {
                    nkey = self.options.nkey orelse return error.MissingNKey;
                }
                raw_sig = try sign_cb(nonce);
            }

            if (raw_sig) |*signature| {
                const Base64Encoder = std.base64.url_safe_no_pad.Encoder;
                const sig_buf = try allocator.alloc(u8, Base64Encoder.calcSize(signature.len));
                sig = Base64Encoder.encode(sig_buf, signature);
            }
        }

        // Create CONNECT JSON object
        const connect_obj = .{
            .verbose = self.options.verbose,
            .pedantic = false,
            .headers = true,
            .no_responders = no_responders,
            .name = client_name,
            .lang = build_options.lang,
            .version = build_options.version,
            .protocol = 1,
            .user = user,
            .pass = password,
            .auth_token = auth_token,
            .nkey = nkey,
            .sig = sig,
            .jwt = jwt,
        };

        try buffer.writer.writeAll("CONNECT ");
        try buffer.writer.print("{f}", .{std.json.fmt(connect_obj, .{ .emit_null_optional_fields = false })});
        try buffer.writer.writeAll("\r\n");
        try buffer.writer.writeAll("PING\r\n");

        // Send via buffer (mutex already held)
        try self.write_buffer.appendUnmetered(buffer.written());

        log.debug("Sent CONNECT+PING during handshake", .{});
    }

    pub fn processInfo(self: *Self, info_json: []const u8) !void {
        log.debug("Received INFO ({} bytes)", .{info_json.len});

        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        // Reset arena to clear any previous server info strings
        _ = self.server_info_arena.reset(.retain_capacity);
        const arena = self.server_info_arena.allocator();

        // Parse JSON directly into ServerInfo struct using leaky parser
        self.server_info = std.json.parseFromSliceLeaky(ServerInfo, arena, info_json, .{ .ignore_unknown_fields = true }) catch |err| {
            log.err("Failed to parse INFO JSON: {}", .{err});
            return;
        };

        // Parse version string into components (like C implementation's _unpackSrvVersion)
        self.server_info.parsed_version = ServerVersion.parse(self.server_info.version);

        log.debug("Parsed server info: id={?s}, version={?s} ({}.{}.{}), max_payload={}, headers={}", .{ self.server_info.server_id, self.server_info.version, self.server_info.parsed_version.major, self.server_info.parsed_version.minor, self.server_info.parsed_version.update, self.server_info.max_payload, self.server_info.headers });

        // A server that requires TLS is unusable without client TLS
        // configuration: fail the handshake with the real cause instead of
        // letting the server reject the plaintext CONNECT.
        if (self.server_info.tls_required and self.tls_rt == null and self.handshake_state == .waiting_for_info) {
            log.err("Server requires TLS but no TLS is configured", .{});
            self.handshake_error = ProtocolError.SecureConnectionRequired;
            self.handshake_state = .failed;
            self.handshake_cond.broadcast(self.io);
            return;
        }

        // Handle handshake if we're waiting for INFO
        if (self.handshake_state == .waiting_for_info) {
            self.sendConnectAndPing() catch |err| {
                if (err == error.Canceled) return err;
                log.err("Failed to send CONNECT+PING: {}", .{err});
                self.handshake_error = err;
                self.handshake_state = .failed;
                self.handshake_cond.broadcast(self.io);
                return;
            };

            self.handshake_state = .waiting_for_pong;
            self.handshake_cond.broadcast(self.io); // Signal state change
            log.debug("Handshake: sent CONNECT+PING, waiting for PONG", .{});
        }

        // Add discovered servers to pool if any connect_urls were provided
        if (self.server_info.connect_urls) |urls| {
            for (urls) |url| {
                // Add as implicit server (discovered, not explicitly configured)
                const was_added = self.server_pool.addServer(url, true) catch |err| {
                    log.warn("Failed to add discovered server: {}", .{err});
                    continue;
                };
                if (was_added) {
                    const servers = self.server_pool.servers.values();
                    log.info("Discovered new server: {s}", .{servers[servers.len - 1].key});
                }
            }
        }
    }

    pub fn processOK(self: *Self) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        log.debug("Received +OK", .{});

        // Handle verbose handshake mode - +OK is expected before PONG
        if (self.handshake_state == .waiting_for_pong and self.options.verbose) {
            log.debug("Received +OK during verbose handshake, waiting for PONG", .{});
            // Continue waiting for PONG - no state change needed
            return;
        }

        // Regular +OK handling (acknowledgment of successful command)
        // No action needed for now
    }

    /// Whether an error reported by the server means the credentials were
    /// rejected (as opposed to a transient or protocol problem).
    fn isAuthError(err: anyerror) bool {
        return switch (err) {
            ProtocolError.AuthorizationViolation,
            ProtocolError.AuthExpired,
            ProtocolError.AuthRevoked,
            ProtocolError.AccountAuthExpired,
            => true,
            else => false,
        };
    }

    /// Maps -ERR message to specific ProtocolError (similar to nats.go approach)
    fn parseProtocolError(err_msg: []const u8, allocator: std.mem.Allocator) ProtocolError {
        const lower_err = std.ascii.allocLowerString(allocator, err_msg) catch return ProtocolError.UnknownServerError;
        defer allocator.free(lower_err);

        // Authentication/Authorization errors
        if (std.mem.containsAtLeast(u8, lower_err, 1, "authorization violation")) {
            return ProtocolError.AuthorizationViolation;
        } else if (std.mem.containsAtLeast(u8, lower_err, 1, "user authentication expired")) {
            return ProtocolError.AuthExpired;
        } else if (std.mem.containsAtLeast(u8, lower_err, 1, "user authentication revoked")) {
            return ProtocolError.AuthRevoked;
        } else if (std.mem.containsAtLeast(u8, lower_err, 1, "account authentication expired")) {
            return ProtocolError.AccountAuthExpired;
        } else if (std.mem.containsAtLeast(u8, lower_err, 1, "permissions violation")) {
            return ProtocolError.PermissionViolation;
        }
        // Connection/Limit errors
        else if (std.mem.containsAtLeast(u8, lower_err, 1, "maximum connections exceeded")) {
            return ProtocolError.MaxConnectionsExceeded;
        } else if (std.mem.containsAtLeast(u8, lower_err, 1, "connection throttling")) {
            return ProtocolError.ConnectionThrottling;
        } else if (std.mem.containsAtLeast(u8, lower_err, 1, "maximum payload violation")) {
            return ProtocolError.MaxPayloadViolation;
        } else if (std.mem.containsAtLeast(u8, lower_err, 1, "maximum subscriptions exceeded")) {
            return ProtocolError.MaxSubscriptionsExceeded;
        }
        // Protocol errors
        else if (std.mem.containsAtLeast(u8, lower_err, 1, "secure connection") and
            std.mem.containsAtLeast(u8, lower_err, 1, "tls required"))
        {
            return ProtocolError.SecureConnectionRequired;
        } else if (std.mem.containsAtLeast(u8, lower_err, 1, "invalid client protocol")) {
            return ProtocolError.InvalidClientProtocol;
        } else if (std.mem.containsAtLeast(u8, lower_err, 1, "unknown protocol operation")) {
            return ProtocolError.UnknownProtocolOperation;
        } else if (std.mem.containsAtLeast(u8, lower_err, 1, "invalid publish subject")) {
            return ProtocolError.InvalidPublishSubject;
        } else if (std.mem.containsAtLeast(u8, lower_err, 1, "no responders requires headers")) {
            return ProtocolError.NoRespondersRequiresHeaders;
        } else if (std.mem.containsAtLeast(u8, lower_err, 1, "failed account registration")) {
            return ProtocolError.FailedAccountRegistration;
        }

        return ProtocolError.UnknownServerError; // Unrecognized error
    }

    /// The subject in `Permissions Violation for Publish to "<subject>"`, or null (a refused
    /// subscription, or another wording).
    fn refusedPublishSubject(err_msg: []const u8) ?[]const u8 {
        const marker = "publish to \"";
        const at = std.ascii.findIgnoreCase(err_msg, marker) orelse return null;
        const rest = err_msg[at + marker.len ..];
        const end = std.mem.indexOfScalar(u8, rest, '"') orelse return null;
        return if (end == 0) null else rest[0..end];
    }

    pub fn processErr(self: *Self, err_msg: []const u8) !void {
        // Call the callback outside of mutex, if provided
        var callback: @TypeOf(self.options.callbacks.error_cb) = null;
        defer if (callback) |cb| cb(self, err_msg);
        // Fail the requests the server refused, after the connection mutex is released.
        var refused_subject: ?[]const u8 = null;
        defer if (refused_subject) |subject| self.response_manager.refuse(subject);

        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        // Parse the protocol error once
        const protocol_err = parseProtocolError(err_msg, self.allocator);

        // Raw peer errors can echo credentials. The application callback still
        // receives the original message; routine logs use only the classification.
        // A permission violation answers one message the account may not send; the connection is
        // fine, and a request so refused fails with it (`refusedPublishSubject`), so only a warning.
        if (protocol_err == ProtocolError.PermissionViolation)
            log.warn("Server protocol error: {}", .{protocol_err})
        else
            log.err("Server protocol error: {}", .{protocol_err});

        // Record an auth verdict the moment the server states it — a mid-session
        // expiry/revocation arrives here on the live socket, not through the reconnect
        // handshake, so a caller that later sees the closed connection can still name
        // the cause (§10cj: JWT expired → re-enroll, not a bare "ConnectionClosed").
        if (isAuthError(protocol_err)) self.final_auth_error = protocol_err;
        if (protocol_err == ProtocolError.PermissionViolation) refused_subject = refusedPublishSubject(err_msg);

        // Handle handshake failure
        if (self.handshake_state.isWaiting()) {
            // Propagate specific protocol errors to client
            self.handshake_error = protocol_err;
            self.handshake_state = .failed;
            self.handshake_cond.broadcast(self.io); // Signal handshake failure
            log.debug("Handshake failed: {}", .{protocol_err});
            // During reconnection there is no caller waiting on connect()
            // to see the error, so report it through the error callback
            // (in the defer, outside the mutex).
            if (self.status == .reconnecting) {
                callback = self.options.callbacks.error_cb;
            }
            return;
        }

        // Invoke error callback (in defer outside of mutex)
        if (self.options.callbacks.error_cb) |cb| {
            callback = cb;
        }
    }

    fn sendPing(self: *Self, comptime lock: bool) !u64 {
        try self.write_buffer.appendUnmetered("PING\r\n");

        if (lock) try self.mutex.lock(self.io);
        defer if (lock) self.mutex.unlock(self.io);

        self.outgoing_pings += 1;
        return self.outgoing_pings;
    }

    fn checkAndSendPing(self: *Self) !void {
        if (self.options.ping_interval.nanoseconds == 0) return;

        const current_time = io_util.now(self.io);
        if (self.ping_time.durationTo(current_time).nanoseconds >= self.options.ping_interval.nanoseconds) {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);

            // Count the PING as outstanding before it can be written:
            // processPong resets the counter under the same mutex, so the
            // PONG can never be processed ahead of the increment. Checking
            // first also avoids queueing another PING onto a connection
            // already deemed stale.
            const current_pings = self.pings_out.fetchAdd(1, .monotonic) + 1;
            if (self.options.max_pings_out > 0 and current_pings > self.options.max_pings_out) {
                log.warn("Stale connection: {} unanswered PINGs", .{current_pings});
                return error.StaleConnection;
            }
            _ = try self.sendPing(false);
            self.ping_time = current_time;
        }
    }

    pub fn processPong(self: *Self) !void {
        const publications_confirmed = blk: {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);

            if (self.handshake_state == .waiting_for_pong) {
                self.handshake_state = .completed;
                self.handshake_cond.broadcast(self.io);
                return;
            }

            self.incoming_pongs += 1;
            self.pong_condition.broadcast(self.io);
            self.pings_out.store(0, .monotonic);
            break :blk self.drain_ping_id != 0 and self.drain_ping_id == self.incoming_pongs;
        };

        self.finishSubscriptionDrains(false);
        if (publications_confirmed) try self.notifyPublishDrainComplete();
    }

    /// Queue a subscription's UNSUB and PING on the same socket. The barrier
    /// blocks drain completion independently of the real pending message count.
    pub fn drainSubscriptionInternal(self: *Self, sub: *Subscription) !void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (sub.isDraining()) return;
        if (self.status != .connected or sub.connection_closed.load(.acquire)) return error.ConnectionClosed;

        sub.drain_barrier_pending.store(true, .release);
        sub.draining.store(true, .release);
        errdefer sub.closeFromConnection();

        var buffer: [128]u8 = undefined;
        const frame = try std.fmt.bufPrint(&buffer, "UNSUB {d}\r\nPING\r\n", .{sub.sid});
        try self.write_buffer.appendUnmetered(frame);
        self.outgoing_pings += 1;
        sub.drain_ping_id = self.outgoing_pings;
    }

    /// Snapshot a bounded batch with references, then act without either
    /// connection lock. Completion can start publication drain (taking mutex),
    /// and releasing a subscription can join its callback task.
    fn finishSubscriptionDrains(self: *Self, failed: bool) void {
        while (true) {
            var ready: [32]*Subscription = undefined;
            var count: usize = 0;
            {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                self.subs_mutex.lockUncancelable(self.io);
                defer self.subs_mutex.unlock(self.io);
                var iter = self.subscriptions.valueIterator();
                while (iter.next()) |ptr| {
                    const sub = ptr.*;
                    const eligible = if (failed)
                        sub.isDraining() and !sub.connection_closed.load(.acquire) and !sub.isDrainComplete()
                    else
                        self.status == .connected and sub.drain_barrier_pending.load(.acquire) and
                            sub.drain_ping_id != 0 and sub.drain_ping_id <= self.incoming_pongs;
                    if (!eligible) continue;
                    sub.drain_ping_id = 0;
                    sub.retain();
                    ready[count] = sub;
                    count += 1;
                    if (count == ready.len) break;
                }
            }
            for (ready[0..count]) |sub| {
                if (failed) sub.closeFromConnection() else sub.finishDrainBarrier();
                sub.release();
            }
            if (count < ready.len) return;
        }
    }

    pub fn processPing(self: *Self) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        try self.write_buffer.appendUnmetered("PONG\r\n");
    }

    fn calculateReconnectDelay(self: *Self, attempts: u32) Io.Duration {
        if (self.options.reconnect.custom_reconnect_delay_cb) |callback| {
            return callback(attempts);
        }

        var delay = self.options.reconnect.reconnect_wait;
        const jitter = self.options.reconnect.reconnect_jitter;

        if (jitter.nanoseconds > 0) {
            var rng = std.Random.DefaultPrng.init(@intCast(io_util.now(self.io).nanoseconds));
            const random_jitter = rng.random().uintLessThan(u64, @intCast(jitter.nanoseconds));
            delay.nanoseconds += random_jitter;
        }

        return delay;
    }

    /// Wait for a reconnect delay while remaining immediately interruptible
    /// by close(). Returns false when the connection became terminal.
    fn waitForReconnectDelay(self: *Self, delay: Io.Duration) !bool {
        const deadline = io_util.deadline(self.io, .{ .duration = .{ .raw = delay, .clock = .awake } });

        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);

        while (self.status == .reconnecting and !io_util.expired(self.io, deadline)) {
            self.status_cond.waitTimeout(self.io, &self.mutex, deadline) catch |err| switch (err) {
                error.Canceled => |e| return e,
                error.Timeout => {},
            };
        }

        return self.status != .closed and self.status != .connection_failed;
    }

    fn resendSubscriptions(self: *Self) !void {
        log.debug("Re-establishing subscriptions", .{});

        // Track SIDs that shouldn't be re-subscribed and must be removed
        var to_remove = ArrayList(u64).empty;
        defer to_remove.deinit(self.allocator);

        // Use a local arena rather than the shared scratch arena: scratch is
        // guarded by the connection mutex, which is not held here, and
        // publishes may use it concurrently during reconnection.
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();

        {
            self.subs_mutex.lockUncancelable(self.io);
            defer self.subs_mutex.unlock(self.io);

            var buffer: std.Io.Writer.Allocating = .init(arena.allocator());
            defer buffer.deinit();

            var iter = self.subscriptions.iterator();
            while (iter.next()) |entry| {
                const sub = entry.value_ptr.*;

                if (sub.isDraining() or sub.connection_closed.load(.acquire)) continue;

                // Check autounsubscribe state
                const max = sub.max_msgs.load(.acquire);
                const delivered = sub.delivered_msgs.load(.acquire);

                var adjusted_max: ?u64 = null;
                if (max > 0) {
                    if (delivered < max) {
                        adjusted_max = max - delivered; // Remaining messages
                    } else {
                        // Already reached limit - don't re-subscribe; remove after unlock
                        log.debug("Subscription {d} ({s}) already reached limit; will remove during reconnect", .{ sub.sid, sub.subject });
                        try to_remove.append(self.allocator, sub.sid);
                        continue;
                    }
                }

                // Send SUB command
                if (sub.queue) |queue| {
                    try buffer.writer.print("SUB {s} {s} {d}\r\n", .{ sub.subject, queue, sub.sid });
                } else {
                    try buffer.writer.print("SUB {s} {d}\r\n", .{ sub.subject, sub.sid });
                }

                // Send UNSUB with remaining limit if needed
                if (adjusted_max) |remaining| {
                    try buffer.writer.print("UNSUB {d} {d}\r\n", .{ sub.sid, remaining });
                    log.debug("Re-subscribed to {s} with sid {d} and autounsubscribe limit {d} (delivered: {d})", .{ sub.subject, sub.sid, remaining, delivered });
                } else {
                    log.debug("Re-subscribed to {s} with sid {d}", .{ sub.subject, sub.sid });
                }
            }

            // Send all subscription commands via write buffer
            if (buffer.written().len > 0) {
                try self.write_buffer.appendUnmetered(buffer.written());
            }
        }

        // Now remove stale subs outside the subs_mutex
        for (to_remove.items) |sid| {
            self.removeSubscriptionInternal(sid);
        }
    }

    /// Waits for handshake completion with timeout (assumes mutex is held)
    /// Returns error if handshake fails or times out
    fn waitForHandshakeCompletion(self: *Self, deadline: Io.Timeout) !void {
        while (!self.handshake_state.isFinished()) {
            if (self.status == .closed or self.status == .connection_failed) {
                return error.ConnectionClosed;
            }

            log.debug("Handshake state: {}", .{self.handshake_state});

            if (io_util.expired(self.io, deadline)) {
                log.err("Handshake timeout", .{});
                self.handshake_error = ConnectionError.Timeout;
                self.handshake_state = .failed;
                self.handshake_cond.broadcast(self.io); // Signal the state change
                break;
            }

            self.handshake_cond.waitTimeout(self.io, &self.mutex, deadline) catch |err| switch (err) {
                error.Canceled => |e| return e,
                error.Timeout => {}, // Continue loop to check conditions
            };
        }

        // Return the handshake error if it failed, or void if successful
        if (self.handshake_state == .completed) {
            return;
        } else {
            return self.handshake_error orelse ConnectionError.ConnectionFailed;
        }
    }

    // JetStream support
    pub fn jetstream(self: *Self, options: JetStreamOptions) JetStream {
        return JetStream.init(self, options);
    }

    // Connection draining
    pub fn drain(self: *Self) !void {
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (self.isDraining() or self.isDrainComplete()) return;
            if (self.status != .connected) return error.ConnectionClosed;
            self.drain_state.store(.draining_subs, .release);
        }
        errdefer self.close();

        // Add one count as a blocker, to avoid early switch to the draining_pubs phase
        _ = self.drain_subscription_count.fetchAdd(1, .release);
        // Release the blocker on every path: bailing out with the count still
        // raised would park waitForDrainCompletion forever.
        defer self.notifySubscriptionDrainComplete();

        // Snapshot the subscriptions under subs_mutex and drain them only
        // after unlocking. Subscription.drain() sends UNSUB through
        // unsubscribeInternal, which takes the connection mutex, so draining
        // while holding subs_mutex would acquire the two in the opposite
        // order from registerSubscription - an AB-BA deadlock against any
        // concurrent subscribe().
        var draining = ArrayList(*Subscription).empty;
        defer {
            for (draining.items) |sub| sub.release();
            draining.deinit(self.allocator);
        }

        {
            self.subs_mutex.lockUncancelable(self.io);
            defer self.subs_mutex.unlock(self.io);

            try draining.ensureTotalCapacity(self.allocator, self.subscriptions.count());
            var iter = self.subscriptions.valueIterator();
            while (iter.next()) |sub_ptr| {
                const sub = sub_ptr.*;
                if (sub.connection_closed.load(.acquire)) continue;
                // Retained so a concurrent teardown cannot free it between
                // the snapshot and the drain below.
                sub.retain();
                draining.appendAssumeCapacity(sub);
                _ = self.drain_subscription_count.fetchAdd(1, .release);
                sub.connection_drain_counted.store(true, .seq_cst);
            }
        }

        for (draining.items) |sub| {
            sub.drain();
            // Enroll even a subscription that completed before the snapshot.
            // The paired seq_cst operations prevent losing completion while
            // a standalone subscription drain races connection drain.
            if (sub.drain_succeeded.load(.seq_cst)) sub.notifyConnectionDrain();
            if (sub.connection_closed.load(.acquire) and !sub.isDrainComplete()) {
                return error.ConnectionClosed;
            }
        }
    }

    pub fn isDraining(self: *Self) bool {
        const state = self.drain_state.load(.acquire);
        switch (state) {
            .draining_subs, .draining_pubs => return true,
            else => return false,
        }
    }

    pub fn isDrainComplete(self: *Self) bool {
        const state = self.drain_state.load(.acquire);
        switch (state) {
            .drain_complete => return true,
            else => return false,
        }
    }

    /// Wait for the connection drain to finish.
    pub fn waitForDrainCompletion(self: *Self, timeout: Io.Timeout) !void {
        const state = self.drain_state.load(.acquire);
        switch (state) {
            .not_draining => {
                const status = self.getStatus();
                if (status == .initialized or status == .closed or status == .connection_failed) {
                    return error.ConnectionClosed;
                }
                return error.NotDraining;
            },
            .drain_complete => return,
            else => {},
        }

        if (timeout == .none) {
            try self.drain_completion.wait(self.io);
        } else {
            try self.drain_completion.waitTimeout(self.io, timeout);
        }

        if (self.drain_state.load(.acquire) != .drain_complete) {
            return error.ConnectionClosed;
        }
    }

    pub fn notifySubscriptionDrainComplete(self: *Self) void {
        // Only decrement if we're in the right state
        const state = self.drain_state.load(.acquire);
        if (state == .draining_subs) {
            const remaining = self.drain_subscription_count.fetchSub(1, .acq_rel);
            std.debug.assert(remaining > 0); // Catch atomic underflow during development
            if (remaining == 1) { // This was the last one
                self.startPublicationDrain();
            }
        }
    }

    fn sendDrainPing(self: *Self) Io.Cancelable!void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        if (self.drain_ping_id > 0) return; // Already sent the last ping

        self.drain_ping_id = self.sendPing(false) catch |err| {
            if (err == error.Canceled) return error.Canceled;
            // A failed append cannot confirm a flush. Wake the waiter with
            // failure and end this socket iteration; never claim drain_complete.
            log.err("Failed to send drain ping: {}", .{err});
            self.drain_completion.set(self.io);
            if (self.exit_signal) |exit| exit.signal(self.io, .close_requested, err);
            return;
        };
    }

    fn notifyPublishDrainComplete(self: *Self) !void {
        const prev_state = self.drain_state.cmpxchgStrong(.draining_pubs, .drain_complete, .acq_rel, .acquire);
        if (prev_state != null) return; // Already completed

        self.drain_completion.set(self.io);

        return error.ShouldClose;
    }

    fn startPublicationDrain(self: *Self) void {
        const prev_state = self.drain_state.cmpxchgStrong(.draining_subs, .draining_pubs, .acq_rel, .acquire);
        if (prev_state != null) return; // Already draining pubs

        self.sendDrainPing() catch |err| switch (err) {
            // This is a void-returning path; re-arm the cancelation so the
            // caller's next cancelation point still observes it. The drain
            // ping is retried by the flusher loop while draining pubs.
            error.Canceled => self.io.recancel(),
        };
    }
};

test "connection can only be connected from its initialized state" {
    const CallbackCounter = struct {
        var closed: std.atomic.Value(u32) = .init(0);

        fn onClosed(_: *Connection) void {
            _ = closed.fetchAdd(1, .monotonic);
        }
    };

    const io = std.testing.io;
    CallbackCounter.closed.store(0, .monotonic);

    var connection = Connection.init(std.testing.allocator, io, .{
        .callbacks = .{ .closed_cb = CallbackCounter.onClosed },
    });
    defer connection.deinit();

    try std.testing.expectEqual(ConnectionStatus.initialized, connection.getStatus());

    connection.close();
    try std.testing.expectEqual(ConnectionStatus.closed, connection.getStatus());
    try std.testing.expectError(error.ConnectionClosed, connection.connect("nats://127.0.0.1:4222"));

    // Closing a never-connected object is silent and idempotent.
    connection.close();
    try std.testing.expectEqual(@as(u32, 0), CallbackCounter.closed.load(.monotonic));
}

test "terminal connection failure wakes all operation waiters exactly once" {
    const Result = enum(u8) {
        pending,
        connection_closed,
        unexpected,
    };
    const Waiters = struct {
        fn saveError(result: *std.atomic.Value(Result), err: anyerror) void {
            result.store(if (err == error.ConnectionClosed) .connection_closed else .unexpected, .release);
        }

        fn flush(connection: *Connection, result: *std.atomic.Value(Result)) void {
            connection.flush() catch |err| return saveError(result, err);
            result.store(.unexpected, .release);
        }

        fn response(manager: *ResponseManager, handle: RequestHandle, result: *std.atomic.Value(Result)) void {
            const msg = manager.waitForResponse(handle, .none) catch |err| return saveError(result, err);
            msg.deinit();
            result.store(.unexpected, .release);
        }

        fn message(subscription: *Subscription, result: *std.atomic.Value(Result)) void {
            const msg = subscription.nextMsg() catch |err| return saveError(result, err);
            msg.deinit();
            result.store(.unexpected, .release);
        }

        fn drain(connection: *Connection, result: *std.atomic.Value(Result)) void {
            connection.waitForDrainCompletion(.none) catch |err| return saveError(result, err);
            result.store(.unexpected, .release);
        }

        fn subscriptionDrain(subscription: *Subscription, result: *std.atomic.Value(Result)) void {
            subscription.waitForDrainCompletion(.none) catch |err| return saveError(result, err);
            result.store(.unexpected, .release);
        }
    };
    const CallbackCounter = struct {
        var disconnected: std.atomic.Value(u32) = .init(0);
        var closed: std.atomic.Value(u32) = .init(0);

        fn onDisconnected(_: *Connection) void {
            _ = disconnected.fetchAdd(1, .monotonic);
        }

        fn onClosed(_: *Connection) void {
            _ = closed.fetchAdd(1, .monotonic);
        }
    };

    const io = std.testing.io;
    CallbackCounter.disconnected.store(0, .monotonic);
    CallbackCounter.closed.store(0, .monotonic);

    var connection = Connection.init(std.testing.allocator, io, .{
        .timeout = .none,
        .callbacks = .{
            .disconnected_cb = CallbackCounter.onDisconnected,
            .closed_cb = CallbackCounter.onClosed,
        },
    });
    defer connection.deinit();
    connection.status = .connected;

    const subscription = try connection.subscribeSync("lifetime.waiter");
    defer subscription.deinit();
    // Keep one synthetic pending delivery so drain() remains in progress.
    subscription_mod.incrementPending(subscription, 0);
    subscription.drain();
    const request_handle = try connection.response_manager.createRequest("test.subject");
    connection.drain_state.store(.draining_pubs, .release);

    var flush_result: std.atomic.Value(Result) = .init(.pending);
    var response_result: std.atomic.Value(Result) = .init(.pending);
    var message_result: std.atomic.Value(Result) = .init(.pending);
    var drain_result: std.atomic.Value(Result) = .init(.pending);
    var subscription_drain_result: std.atomic.Value(Result) = .init(.pending);

    var waiters: Io.Group = .init;
    defer waiters.cancel(io);
    try waiters.concurrent(io, Waiters.flush, .{ &connection, &flush_result });
    try waiters.concurrent(io, Waiters.response, .{ &connection.response_manager, request_handle, &response_result });
    try waiters.concurrent(io, Waiters.message, .{ subscription, &message_result });
    try waiters.concurrent(io, Waiters.drain, .{ &connection, &drain_result });
    try waiters.concurrent(io, Waiters.subscriptionDrain, .{ subscription, &subscription_drain_result });

    // failTerminally must make progress even when flush has no timeout and
    // the server never supplies a PONG.
    connection.failTerminally(true);
    try waiters.await(io);

    try std.testing.expectEqual(Result.connection_closed, flush_result.load(.acquire));
    try std.testing.expectEqual(Result.connection_closed, response_result.load(.acquire));
    try std.testing.expectEqual(Result.connection_closed, message_result.load(.acquire));
    try std.testing.expectEqual(Result.connection_closed, drain_result.load(.acquire));
    try std.testing.expectEqual(Result.connection_closed, subscription_drain_result.load(.acquire));
    try std.testing.expectEqual(@as(u32, 1), CallbackCounter.disconnected.load(.monotonic));
    try std.testing.expectEqual(@as(u32, 1), CallbackCounter.closed.load(.monotonic));
    try std.testing.expectError(error.ConnectionClosed, connection.reconnect());

    // Repeated terminal paths must not repeat callbacks.
    connection.failTerminally(true);
    connection.close();
    try std.testing.expectEqual(@as(u32, 1), CallbackCounter.disconnected.load(.monotonic));
    try std.testing.expectEqual(@as(u32, 1), CallbackCounter.closed.load(.monotonic));
}

test "detaching a subscription wakes its drain waiter" {
    const io = std.testing.io;
    var connection = Connection.init(std.testing.allocator, io, .{});
    defer connection.deinit();
    connection.status = .connected;

    const subscription = try connection.subscribeSync("lifetime.detached-drain");
    defer subscription.deinit();

    // Keep drain pending, then detach the subscription from the connection's
    // active table. It must become terminal even though closeWaiters can no
    // longer discover it through that table.
    subscription_mod.incrementPending(subscription, 0);
    subscription.drain();
    connection.removeSubscriptionInternal(subscription.sid);

    try std.testing.expectError(error.ConnectionClosed, subscription.waitForDrainCompletion(.none));
}

test "close is reentrant from manager callbacks" {
    const CallbackCounter = struct {
        var disconnected: std.atomic.Value(u32) = .init(0);
        var reconnected: std.atomic.Value(u32) = .init(0);
        var closed: std.atomic.Value(u32) = .init(0);

        fn onDisconnected(connection: *Connection) void {
            _ = disconnected.fetchAdd(1, .monotonic);
            connection.close();
        }

        fn onReconnected(connection: *Connection) void {
            _ = reconnected.fetchAdd(1, .monotonic);
            connection.close();
        }

        fn onClosed(connection: *Connection) void {
            _ = closed.fetchAdd(1, .monotonic);
            connection.close();
        }
    };
    const ManagerCallbacks = struct {
        fn terminal(connection: *Connection) Io.Cancelable!void {
            connection.failTerminally(true);
        }

        fn reconnected(connection: *Connection) Io.Cancelable!void {
            connection.options.callbacks.reconnected_cb.?(connection);
        }
    };

    const io = std.testing.io;
    CallbackCounter.disconnected.store(0, .monotonic);
    CallbackCounter.reconnected.store(0, .monotonic);
    CallbackCounter.closed.store(0, .monotonic);

    // Terminal callbacks execute in manager_task in production. Both
    // callbacks close recursively; joining manager_task from close() would
    // make this task wait for itself forever.
    {
        var connection = Connection.init(std.testing.allocator, io, .{
            .callbacks = .{
                .disconnected_cb = CallbackCounter.onDisconnected,
                .closed_cb = CallbackCounter.onClosed,
            },
        });
        defer connection.deinit();
        connection.status = .connected;

        try connection.manager_task.concurrent(io, ManagerCallbacks.terminal, .{&connection});
        try connection.manager_task.await(io);

        try std.testing.expectEqual(ConnectionStatus.closed, connection.getStatus());
        try std.testing.expectEqual(@as(u32, 1), CallbackCounter.disconnected.load(.monotonic));
        try std.testing.expectEqual(@as(u32, 1), CallbackCounter.closed.load(.monotonic));
    }

    // reconnected_cb is also invoked directly by manager_task.
    {
        CallbackCounter.closed.store(0, .monotonic);
        var connection = Connection.init(std.testing.allocator, io, .{
            .callbacks = .{
                .reconnected_cb = CallbackCounter.onReconnected,
                .closed_cb = CallbackCounter.onClosed,
            },
        });
        defer connection.deinit();
        connection.status = .connected;

        try connection.manager_task.concurrent(io, ManagerCallbacks.reconnected, .{&connection});
        try connection.manager_task.await(io);

        try std.testing.expectEqual(ConnectionStatus.closed, connection.getStatus());
        try std.testing.expectEqual(@as(u32, 1), CallbackCounter.reconnected.load(.monotonic));
        try std.testing.expectEqual(@as(u32, 1), CallbackCounter.closed.load(.monotonic));
    }
}

test "close is safe from a reader error callback" {
    const CallbackCounter = struct {
        var errors: std.atomic.Value(u32) = .init(0);
        var closed: std.atomic.Value(u32) = .init(0);

        fn onError(connection: *Connection, _: []const u8) void {
            _ = errors.fetchAdd(1, .monotonic);
            connection.close();
        }

        fn onClosed(connection: *Connection) void {
            _ = closed.fetchAdd(1, .monotonic);
            connection.close();
        }
    };
    const Tasks = struct {
        fn reader(connection: *Connection) void {
            connection.options.callbacks.error_cb.?(connection, "test error");
        }

        fn manager(connection: *Connection) Io.Cancelable!void {
            var reader_task = connection.io.concurrent(reader, .{connection}) catch @panic("failed to start test reader");
            defer reader_task.cancel(connection.io);
            reader_task.await(connection.io);
        }
    };

    const io = std.testing.io;
    CallbackCounter.errors.store(0, .monotonic);
    CallbackCounter.closed.store(0, .monotonic);

    var connection = Connection.init(std.testing.allocator, io, .{
        .callbacks = .{
            .error_cb = CallbackCounter.onError,
            .closed_cb = CallbackCounter.onClosed,
        },
    });
    defer connection.deinit();
    connection.status = .connected;

    // The manager owns and awaits the reader, matching runConnection. A
    // synchronous manager cancel from the reader callback creates a join
    // cycle: reader -> manager -> reader.
    try connection.manager_task.concurrent(io, Tasks.manager, .{&connection});
    try connection.manager_task.await(io);

    try std.testing.expectEqual(ConnectionStatus.closed, connection.getStatus());
    try std.testing.expectEqual(@as(u32, 1), CallbackCounter.errors.load(.monotonic));
    try std.testing.expectEqual(@as(u32, 1), CallbackCounter.closed.load(.monotonic));
}

test "a permission violation names the refused publish subject" {
    try std.testing.expectEqualStrings("$JS.API.DIRECT.GET.S", Connection.refusedPublishSubject("'Permissions Violation for Publish to \"$JS.API.DIRECT.GET.S\"'").?);
    try std.testing.expectEqualStrings("a.b", Connection.refusedPublishSubject("Permissions Violation for Publish to \"a.b\"").?);
    try std.testing.expect(Connection.refusedPublishSubject("'Permissions Violation for Subscription to \"x\"'") == null);
    try std.testing.expect(Connection.refusedPublishSubject("'Permissions Violation for Publish to \"\"'") == null);
    try std.testing.expect(Connection.refusedPublishSubject("'Maximum Payload Violation'") == null);
}

test "a refused request fails at once; a refusal of another message leaves it waiting" {
    var connection = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer connection.deinit();
    connection.status = .connected;

    const handle = try connection.response_manager.createRequest("$JS.API.DIRECT.GET.S");
    defer connection.response_manager.cleanupRequest(handle);
    try connection.processErr("'Permissions Violation for Publish to \"zb.denied\"'");
    try std.testing.expectError(error.Timeout, connection.response_manager.waitForResponse(handle, .{ .duration = .{ .raw = .fromMilliseconds(10), .clock = .awake } }));

    const refused = try connection.response_manager.createRequest("$JS.API.DIRECT.GET.S");
    defer connection.response_manager.cleanupRequest(refused);
    try connection.processErr("'Permissions Violation for Publish to \"$JS.API.DIRECT.GET.S\"'");
    try std.testing.expectError(error.PermissionViolation, connection.response_manager.waitForResponse(refused, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } }));
}

test "close interrupts reconnect delay" {
    const Result = enum(u8) { pending, interrupted, unexpected };
    const Task = struct {
        fn run(connection: *Connection, result: *std.atomic.Value(Result)) Io.Cancelable!void {
            const retry = try connection.waitForReconnectDelay(.fromSeconds(60));
            result.store(if (retry) .unexpected else .interrupted, .release);
        }
    };

    const io = std.testing.io;
    var connection = Connection.init(std.testing.allocator, io, .{});
    defer connection.deinit();
    connection.status = .reconnecting;

    var result: std.atomic.Value(Result) = .init(.pending);
    try connection.manager_task.concurrent(io, Task.run, .{ &connection, &result });
    connection.close();
    try connection.manager_task.await(io);

    try std.testing.expectEqual(Result.interrupted, result.load(.acquire));
}

test "resolveTlsOptions: tls is sticky across the whole pool" {
    var pool = ServerPool.init(std.testing.allocator);
    defer pool.deinit();

    // Plaintext pool: no TLS.
    _ = try pool.addServer("nats://one:4222", false);
    try std.testing.expect(resolveTlsOptions(null, &pool) == null);

    // A discovered (implicit) server never enables TLS by itself.
    _ = try pool.addServer("127.0.0.1:4223", true);
    try std.testing.expect(resolveTlsOptions(null, &pool) == null);

    // One explicit tls:// URL upgrades every server, including the
    // implicit ones that arrive as bare host:port.
    _ = try pool.addServer("tls://two:4222", false);
    const resolved = resolveTlsOptions(null, &pool);
    try std.testing.expect(resolved != null);
    try std.testing.expect(!resolved.?.insecure_skip_verify);

    // Explicit options always win.
    const custom: TlsOptions = .{ .insecure_skip_verify = true };
    try std.testing.expect(resolveTlsOptions(custom, &pool).?.insecure_skip_verify);
}

test "connect resolves tls from a duplicate tls:// URL in the list" {
    if (!build_options.use_tls) return error.SkipZigTest;

    const io = std.testing.io;

    // Grab an ephemeral port and close the listener so the connection
    // attempt fails; what is under test is the TLS resolution, which
    // happens before any connecting.
    const listen_address: net.IpAddress = .{ .ip4 = .loopback(0) };
    var server = try listen_address.listen(io, .{});
    const port = server.socket.address.getPort();
    server.deinit(io);

    var connection = Connection.init(std.testing.allocator, io, .{});
    defer connection.deinit();

    var url_buf: [128]u8 = undefined;
    // The tls:// URL is a host:port duplicate of the plaintext one, so
    // the pool drops it; the scheme must still enable TLS.
    const url = try std.fmt.bufPrint(&url_buf, "nats://127.0.0.1:{d},tls://127.0.0.1:{d}", .{ port, port });

    _ = connection.connect(url) catch {};
    try std.testing.expect(connection.resolved_tls != null);
}

test "addServer with a tls:// duplicate of a pooled server upgrades the pool" {
    if (!build_options.use_tls) return error.SkipZigTest;

    const io = std.testing.io;
    var connection = Connection.init(std.testing.allocator, io, .{});
    defer connection.deinit();

    try connection.addServer("nats://example:4222");
    try std.testing.expect(connection.resolved_tls == null);

    // Deduplicated by host:port in the pool, but the scheme must still
    // enable TLS for the whole pool.
    try connection.addServer("tls://example:4222");
    try std.testing.expect(connection.resolved_tls != null);
}

test "addServer with a tls:// URL fails without pool changes when TLS is compiled out" {
    if (build_options.use_tls) return error.SkipZigTest;

    const io = std.testing.io;
    var connection = Connection.init(std.testing.allocator, io, .{});
    defer connection.deinit();

    try std.testing.expectError(error.TlsNotConfigured, connection.addServer("tls://example:4222"));
    try std.testing.expectEqual(@as(usize, 0), connection.server_pool.getSize());
    try std.testing.expect(connection.resolved_tls == null);
}

test "connect with TLS options fails when TLS is compiled out" {
    if (build_options.use_tls) return error.SkipZigTest;

    const io = std.testing.io;
    var connection = Connection.init(std.testing.allocator, io, .{
        .tls = .{},
    });
    defer connection.deinit();

    try std.testing.expectError(error.TlsNotConfigured, connection.connect("nats://127.0.0.1:4222"));
}

test "critical publish validates every effective reply before appending bytes" {
    var connection = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer connection.deinit();
    connection.status = .connected;
    var message = Message.init(std.testing.allocator);
    defer message.deinit();
    message.subject = "safe.subject";
    message.data = "x";
    for ([_]bool{ false, true }) |headers| {
        if (headers) try message.headerSet("X-Test", "value");
        for ([_][]const u8{ "", "bad reply", "bad\treply", "bad\rreply", "bad\nreply", "reply\r\nPING" }) |reply| {
            message.reply = reply;
            const before = connection.write_buffer.queue.getItemsAvailable();
            try std.testing.expectError(error.InvalidSubject, connection.publishMsg(&message));
            try std.testing.expectError(error.InvalidSubject, connection.publishRequest(message.subject, reply, message.data));
            try std.testing.expectError(error.InvalidSubject, connection.publishRequestMsg(&message, reply));
            try std.testing.expectEqual(before, connection.write_buffer.queue.getItemsAvailable());
        }
        // A valid explicit override is the effective reply, even if the
        // unused stored reply is invalid. No public behavior is widened.
        try connection.publishRequestMsg(&message, "safe.reply");
    }
}

test "critical subscription drain retains arrivals until its own pong" {
    var connection = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer connection.deinit();
    connection.status = .connected;
    const sub = try connection.subscribeSync("critical.drain");
    defer sub.deinit();
    sub.setPendingLimits(1, 0);
    _ = try connection.sendPing(false); // An earlier flush/keepalive PONG.
    sub.drain();
    try std.testing.expect(!sub.isDrainComplete());
    try std.testing.expectEqual(@as(u32, 0), sub.pending_msgs.load(.acquire));
    try connection.processPong();
    try std.testing.expect(!sub.isDrainComplete());
    const msg = try connection.newMsg();
    msg.subject = sub.subject;
    msg.sid = sub.sid;
    msg.data = "in flight";
    try connection.processMsg(msg);
    try std.testing.expectEqual(@as(u32, 1), sub.pending_msgs.load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), sub.dropped());
    const received = try sub.nextMsg();
    received.deinit();
    try std.testing.expect(!sub.isDrainComplete()); // Empty, but no barrier yet.
    try connection.processPong();
    try sub.waitForDrainCompletion(.none);
    try std.testing.expect(sub.isDrainComplete());
    try std.testing.expectError(error.ConnectionClosed, sub.nextMsg());
}

test "critical connection drain finishes callbacks before its publication barrier" {
    var connection = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer connection.deinit();
    connection.status = .connected;
    const sub = try connection.subscribeSync("critical.handler");
    defer sub.deinit();
    subscription_mod.incrementPending(sub, 0); // A callback still running.
    try connection.drain();
    try std.testing.expectError(error.DrainInProgress, connection.subscribeSync("too.late"));
    try connection.processPong(); // Confirms UNSUB, not the callback's reply.
    try std.testing.expect(!sub.isDrainComplete());
    try connection.publish("handler.reply", "done");
    subscription_mod.decrementPending(sub, 0);
    try std.testing.expect(sub.isDrainComplete());
    try std.testing.expect(!connection.isDrainComplete());
    try std.testing.expectError(error.DrainInProgress, connection.publish("too.late", "x"));
    try std.testing.expectError(error.ShouldClose, connection.processPong());
    try connection.waitForDrainCompletion(.none);
    try std.testing.expectError(error.DrainInProgress, connection.publish("after.completion", "x"));
}

test "critical drain on an old socket cannot complete after reconnect" {
    var connection = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer connection.deinit();
    connection.status = .connected;
    const sub = try connection.subscribeSync("critical.old.socket");
    defer sub.deinit();
    sub.drain();
    connection.status = .reconnecting;
    connection.finishSubscriptionDrains(true);
    try std.testing.expectError(error.ConnectionClosed, sub.waitForDrainCompletion(.none));
    try std.testing.expect(!sub.isDrainComplete());
    connection.status = .connected;
    connection.outgoing_pings = 0;
    connection.incoming_pongs = 0;
    connection.write_buffer.reset();
    try connection.resendSubscriptions();
    try std.testing.expectEqual(@as(usize, 0), connection.write_buffer.queue.getItemsAvailable());
    try connection.processPong();
    try std.testing.expect(!sub.isDrainComplete());
}

test "critical failed drain writes never report success" {
    var connection = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer connection.deinit();
    connection.status = .connected;
    const sub = try connection.subscribeSync("critical.failed.write");
    defer sub.deinit();
    connection.write_buffer.close();
    sub.drain();
    try std.testing.expectError(error.ConnectionClosed, sub.waitForDrainCompletion(.none));
    try std.testing.expect(!sub.isDrainComplete());

    var empty = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer empty.deinit();
    empty.status = .connected;
    empty.write_buffer.close();
    try empty.drain();
    try std.testing.expectError(error.ConnectionClosed, empty.waitForDrainCompletion(.none));
    try std.testing.expect(!empty.isDrainComplete());
}

test "critical connection drain counts already completed subscriptions once" {
    var connection = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer connection.deinit();
    connection.status = .connected;
    const sub = try connection.subscribeSync("critical.completed");
    defer sub.deinit();
    sub.drain();
    try connection.processPong();
    try std.testing.expect(sub.isDrainComplete());
    try connection.drain();
    try std.testing.expectError(error.ShouldClose, connection.processPong());
    try connection.waitForDrainCompletion(.none);
    try std.testing.expectEqual(@as(u32, 0), connection.drain_subscription_count.load(.acquire));
}

test "critical explicit subscription teardown fails an enrolled connection drain" {
    var connection = Connection.init(std.testing.allocator, std.testing.io, .{});
    defer connection.deinit();
    connection.status = .connected;
    const sub = try connection.subscribeSync("critical.aborted");
    try connection.drain();
    sub.deinit();
    try std.testing.expectError(error.ConnectionClosed, connection.waitForDrainCompletion(.none));
    try std.testing.expect(!connection.isDrainComplete());
}

fn budgetTestTimeout() Io.Timeout {
    return .{ .duration = .{ .raw = .fromMilliseconds(80), .clock = .awake } };
}

test "budget connection options reach the inbound parser" {
    var nc = Connection.init(std.testing.allocator, std.testing.io, .{
        .read_limits = .{ .max_control_line = 128, .max_payload = 1024, .max_headers = 256 },
    });
    defer nc.deinit();
    try std.testing.expectEqual(@as(usize, 128), nc.parser.limits.max_control_line);
    try std.testing.expectEqual(@as(usize, 1024), nc.parser.limits.max_payload);
    try std.testing.expectEqual(@as(usize, 256), nc.parser.limits.max_headers);
}

test "deadline initial connect cancels stalled DNS and IP dialing" {
    const Backend = struct {
        fn dial(_: ?*anyopaque, _: *const net.IpAddress, _: net.IpAddress.ConnectOptions) net.IpAddress.ConnectError!net.Socket {
            try std.testing.io.sleep(.fromSeconds(3), .awake);
            return error.ConnectionRefused;
        }
        fn lookup(_: ?*anyopaque, _: net.HostName, queue: *Io.Queue(net.HostName.LookupResult), _: net.HostName.LookupOptions) net.HostName.LookupError!void {
            defer queue.close(std.testing.io);
            try std.testing.io.sleep(.fromSeconds(3), .awake);
            return error.UnknownHostName;
        }
    };
    const base = std.testing.io;
    for ([_]bool{ false, true }) |dns| {
        var vtable = base.vtable.*;
        if (dns) vtable.netLookup = Backend.lookup else vtable.netConnectIp = Backend.dial;
        const io: Io = .{ .userdata = base.userdata, .vtable = &vtable };
        var nc = Connection.init(std.testing.allocator, io, .{ .timeout = budgetTestTimeout() });
        defer nc.deinit();
        const start = io_util.now(io);
        try std.testing.expectError(error.Timeout, nc.connect(if (dns) "nats://audit.invalid:4222" else "nats://127.0.0.1:4222"));
        try std.testing.expect(start.untilNow(io, .awake).nanoseconds < Io.Duration.fromSeconds(1).nanoseconds);
        try std.testing.expect(!nc.isConnected());
    }
}

test "deadline request and requestMany include full write admission" {
    const Watchdog = struct {
        fn release(nc: *Connection) void {
            nc.io.sleep(.fromSeconds(2), .awake) catch return;
            nc.write_buffer.reset();
        }
    };
    const io = std.testing.io;
    for ([_]bool{ false, true }) |many| {
        var nc = Connection.init(std.testing.allocator, io, .{ .write_buffer_limit = 8 });
        defer nc.deinit();
        nc.status = .connected;
        try nc.write_buffer.appendUnmetered("occupied");
        var watchdog = try io.concurrent(Watchdog.release, .{&nc});
        defer watchdog.cancel(io);
        const start = io_util.now(io);
        if (many) {
            try std.testing.expectError(error.Timeout, nc.requestMany("blocked", "x", budgetTestTimeout(), .{}));
        } else {
            try std.testing.expectError(error.Timeout, nc.request("blocked", "x", budgetTestTimeout()));
        }
        try std.testing.expect(start.untilNow(io, .awake).nanoseconds < Io.Duration.fromSeconds(1).nanoseconds);
        nc.response_manager.pending_mutex.lockUncancelable(io);
        const pending = nc.response_manager.pending_responses.count();
        nc.response_manager.pending_mutex.unlock(io);
        try std.testing.expectEqual(@as(u32, 0), pending);
    }
}

test "deadline flush includes reconnect wait before sending its ping" {
    const Watchdog = struct {
        fn closeLater(nc: *Connection) void {
            nc.io.sleep(.fromSeconds(2), .awake) catch return;
            nc.close();
        }
    };
    const io = std.testing.io;
    var nc = Connection.init(std.testing.allocator, io, .{ .timeout = budgetTestTimeout() });
    defer nc.deinit();
    nc.status = .reconnecting;
    var watchdog = try io.concurrent(Watchdog.closeLater, .{&nc});
    defer watchdog.cancel(io);
    const start = io_util.now(io);
    try std.testing.expectError(error.Timeout, nc.flush());
    try std.testing.expectEqual(@as(u32, 0), nc.outgoing_pings);
    try std.testing.expect(start.untilNow(io, .awake).nanoseconds < Io.Duration.fromSeconds(1).nanoseconds);
}
