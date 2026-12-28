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

// Re-export key types and functions
pub const Connection = @import("connection.zig").Connection;
pub const ParserLimits = @import("parser.zig").Parser.Limits;
pub const ConnectionOptions = @import("connection.zig").ConnectionOptions;
pub const TlsOptions = @import("connection.zig").TlsOptions;
pub const ConnectionStatus = @import("connection.zig").ConnectionStatus;
pub const ConnectionError = @import("connection.zig").ConnectionError;
pub const ProtocolError = @import("connection.zig").ProtocolError;
pub const PublishError = @import("connection.zig").PublishError;
pub const Message = @import("message.zig").Message;
pub const Subscription = @import("subscription.zig").Subscription;
pub const MsgHandler = @import("subscription.zig").MsgHandler;
pub const createMsgHandler = @import("subscription.zig").createMsgHandler;
pub const ServerPool = @import("server_pool.zig").ServerPool;
pub const Server = @import("server_pool.zig").Server;
pub const inbox = @import("inbox.zig");
pub const nuid = @import("nuid.zig");

// JetStream types
pub const JetStream = @import("jetstream.zig").JetStream;
pub const JetStreamOptions = @import("jetstream.zig").JetStreamOptions;
pub const JetStreamError = @import("jetstream_errors.zig").JetStreamError;
pub const PublishOptions = @import("jetstream.zig").PublishOptions;
pub const StreamConfig = @import("jetstream.zig").StreamConfig;
pub const StreamInfo = @import("jetstream.zig").StreamInfo;
pub const StreamPurgeRequest = @import("jetstream.zig").StreamPurgeRequest;
pub const ConsumerConfig = @import("jetstream.zig").ConsumerConfig;
pub const ConsumerInfo = @import("jetstream.zig").ConsumerInfo;
pub const AckError = @import("jetstream_message.zig").AckError;

// JetStream Push Subscription types
pub const JetStreamMessage = @import("jetstream.zig").JetStreamMessage;
pub const MsgMetadata = @import("jetstream.zig").MsgMetadata;
pub const SequencePair = @import("jetstream.zig").SequencePair;
pub const JetStreamSubscription = @import("jetstream.zig").JetStreamSubscription;

// JetStream Pull Subscription types
pub const PullSubscription = @import("jetstream.zig").PullSubscription;
pub const FetchRequest = @import("jetstream.zig").FetchRequest;
pub const MessageBatch = @import("jetstream.zig").MessageBatch;
pub const PullInbox = @import("jetstream.zig").PullInbox;
pub const MultiBatch = @import("jetstream.zig").MultiBatch;

// JetStream KV types
pub const KV = @import("jetstream_kv.zig").KV;
pub const KVManager = @import("jetstream_kv.zig").KVManager;
pub const KVEntry = @import("jetstream_kv.zig").KVEntry;
pub const KVWatcher = @import("jetstream_kv.zig").KVWatcher;
pub const WatchOptions = @import("jetstream_kv.zig").WatchOptions;
pub const KVStatus = @import("jetstream_kv.zig").KVStatus;
pub const KVConfig = @import("jetstream_kv.zig").KVConfig;
pub const PutOptions = @import("jetstream_kv.zig").PutOptions;
pub const KVOperation = @import("jetstream_kv.zig").KVOperation;
pub const KVError = @import("jetstream_kv.zig").KVError;
// Validation functions
pub const validateStreamName = @import("validation.zig").validateStreamName;
pub const validateConsumerName = @import("validation.zig").validateConsumerName;
pub const validateSubject = @import("validation.zig").validateSubject;
pub const max_subject_len = @import("validation.zig").max_subject_len;
pub const validateQueueName = @import("validation.zig").validateQueueName;
pub const validateKVBucketName = @import("validation.zig").validateKVBucketName;
pub const validateKVKeyName = @import("validation.zig").validateKVKeyName;
pub const validateOSBucketName = @import("validation.zig").validateOSBucketName;
pub const validateOSObjectName = @import("validation.zig").validateOSObjectName;

// Utility types
pub const Result = @import("result.zig").Result;

// JetStream Object Store types
pub const ObjectStore = @import("jetstream_objstore.zig").ObjectStore;
pub const ObjectStoreManager = @import("jetstream_objstore.zig").ObjectStoreManager;
pub const ObjectMeta = @import("jetstream_objstore.zig").ObjectMeta;
pub const SliceReader = @import("jetstream_objstore.zig").SliceReader;
pub const ObjectInfo = @import("jetstream_objstore.zig").ObjectInfo;
pub const ObjectStoreConfig = @import("jetstream_objstore.zig").ObjectStoreConfig;
pub const ObjectStoreError = @import("jetstream_objstore.zig").ObjectStoreError;
pub const ObjectResult = @import("jetstream_objstore.zig").ObjectResult;

pub const nkeys = @import("nkeys.zig");
pub const creds = @import("creds.zig");

// Removed top-level connect functions - use Connection.init() and Connection.connect() directly

test {
    std.testing.refAllDecls(@This());
    _ = @import("net_util.zig");
    _ = @import("atomic_u64.zig");
    // The TLS tests run a real tls.zig server, which the stub module does
    // not provide; with TLS compiled out the whole file is skipped.
    if (@import("build_options").use_tls) {
        _ = @import("tls_test.zig");
    }
    _ = @import("nkeys.zig");
    _ = @import("creds.zig");
    _ = @import("queue.zig");
    _ = @import("jetstream.zig");
    _ = @import("jetstream_message.zig");
    _ = @import("jetstream_kv.zig");
    _ = @import("jetstream_objstore.zig");
}

/// Reference every public declaration of `T`, and of every public type it
/// exposes, so the semantic analyzer walks their bodies.
///
/// `std.testing.refAllDecls` only covers one level, which is not enough here:
/// the interesting declarations are methods on re-exported types rather than
/// on this module.
fn refAllDeclsRecursive(comptime T: type) void {
    inline for (comptime std.meta.declarations(T)) |decl_name| {
        if (@TypeOf(@field(T, decl_name)) == type) {
            switch (@typeInfo(@field(T, decl_name))) {
                .@"struct", .@"enum", .@"union", .@"opaque" => refAllDeclsRecursive(@field(T, decl_name)),
                else => {},
            }
        }
        _ = &@field(T, decl_name);
    }
}

// Zig only analyses a `pub fn` once something references it, so a public
// function nothing calls can carry a type error indefinitely. kvBucket did
// exactly that: it never compiled, and nothing in the tree called it, so
// only a downstream user would ever have found out. Referencing the public
// surface here makes the compiler check it as part of the unit test build.
test "public declarations type-check" {
    refAllDeclsRecursive(@This());
}
