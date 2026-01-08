const std = @import("std");
const types = @import("../common/types.zig");
const errors = @import("../common/error.zig");
const Log = @import("../storage/log.zig").Log;

const Message = types.Message;
const Offset = types.Offset;
const PartitionId = types.PartitionId;
const TopicName = types.TopicName;
const ZigKafkaError = errors.ZigKafkaError;

pub const Partition = struct {
    id: PartitionId,
    topic: []const u8, // Owned by this partition
    log: Log,
    mutex: std.Thread.Mutex,
    leader: ?u32,
    replicas: std.ArrayList(u32),
    in_sync_replicas: std.ArrayList(u32),

    pub fn init(allocator: std.mem.Allocator, topic: TopicName, id: PartitionId, log_dir: []const u8) !Partition {
        const log = try Log.init(allocator, log_dir, topic, id);

        return Partition{
            .id = id,
            .topic = try allocator.dupe(u8, topic),
            .log = log,
            .mutex = std.Thread.Mutex{},
            .leader = null,
            .replicas = std.ArrayList(u32).init(allocator),
            .in_sync_replicas = std.ArrayList(u32).init(allocator),
        };
    }

    pub fn deinit(self: *Partition, allocator: std.mem.Allocator) void {
        self.log.deinit();
        allocator.free(self.topic);
        self.replicas.deinit();
        self.in_sync_replicas.deinit();
    }

    pub fn append(self: *Partition, message: *Message) !Offset {
        self.mutex.lock();
        defer self.mutex.unlock();
        return self.log.append(message);
    }

    pub fn read(self: *Partition, offset: Offset, max_bytes: u32) ![]Message {
        self.mutex.lock();
        defer self.mutex.unlock();
        return self.log.read(offset, max_bytes);
    }

    pub fn getHighWatermark(self: *Partition) Offset {
        return self.log.getHighWatermark();
    }

    pub fn getLogStartOffset(self: *Partition) Offset {
        _ = self;
        return 0;
    }
};

pub const PartitionManager = struct {
    allocator: std.mem.Allocator,
    partitions: std.HashMap(PartitionKey, Partition, PartitionKeyContext, std.hash_map.default_max_load_percentage),
    log_dir: []const u8,
    rwlock: std.Thread.RwLock,

    pub fn init(allocator: std.mem.Allocator, log_dir: []const u8) !PartitionManager {
        return PartitionManager{
            .allocator = allocator,
            .partitions = std.HashMap(PartitionKey, Partition, PartitionKeyContext, std.hash_map.default_max_load_percentage).init(allocator),
            .log_dir = try allocator.dupe(u8, log_dir),
            .rwlock = std.Thread.RwLock{},
        };
    }

    pub fn deinit(self: *PartitionManager) void {
        self.rwlock.lock();
        defer self.rwlock.unlock();

        var iterator = self.partitions.iterator();
        while (iterator.next()) |entry| {
            var partition = entry.value_ptr;
            partition.deinit(self.allocator);
        }
        self.partitions.deinit();
        self.allocator.free(self.log_dir);
    }

    pub fn createPartition(self: *PartitionManager, topic: TopicName, partition_id: PartitionId) !void {
        self.rwlock.lock();
        defer self.rwlock.unlock();

        const partition = try Partition.init(self.allocator, topic, partition_id, self.log_dir);
        const key = PartitionKey{
            .topic = partition.topic, // Use the owned string from partition
            .partition = partition_id,
        };

        const result = try self.partitions.getOrPut(key);
        if (result.found_existing) {
            // Clean up the partition we just created since one already exists
            var temp_partition = partition;
            temp_partition.deinit(self.allocator);
            return ZigKafkaError.PartitionAlreadyExists;
        }

        result.value_ptr.* = partition;
    }

    pub fn getPartition(self: *PartitionManager, topic: TopicName, partition_id: PartitionId) !*Partition {
        const key = PartitionKey{
            .topic = topic,
            .partition = partition_id,
        };
        return self.partitions.getPtr(key) orelse ZigKafkaError.PartitionNotFound;
    }

    pub fn appendToPartition(self: *PartitionManager, topic: TopicName, partition_id: PartitionId, message: *Message) !Offset {
        self.rwlock.lockShared();
        defer self.rwlock.unlockShared();
        const partition = try self.getPartition(topic, partition_id);
        return partition.append(message);
    }

    pub fn readFromPartition(self: *PartitionManager, topic: TopicName, partition_id: PartitionId, offset: Offset, max_bytes: u32) ![]Message {
        self.rwlock.lockShared();
        defer self.rwlock.unlockShared();
        const partition = try self.getPartition(topic, partition_id);
        return partition.read(offset, max_bytes);
    }

    pub fn deletePartition(self: *PartitionManager, topic: TopicName, partition_id: PartitionId) !void {
        self.rwlock.lock();
        defer self.rwlock.unlock();

        const key = PartitionKey{
            .topic = topic,
            .partition = partition_id,
        };

        const removed = self.partitions.fetchRemove(key) orelse return ZigKafkaError.PartitionNotFound;
        var partition = removed.value;
        partition.deinit(self.allocator);
    }

    pub fn listPartitions(self: *PartitionManager, allocator: std.mem.Allocator) ![]PartitionKey {
        self.rwlock.lockShared();
        defer self.rwlock.unlockShared();
        var result = std.ArrayList(PartitionKey).init(allocator);

        var iterator = self.partitions.iterator();
        while (iterator.next()) |entry| {
            try result.append(entry.key_ptr.*);
        }

        return result.toOwnedSlice();
    }
};

const PartitionKey = struct {
    topic: []const u8,
    partition: PartitionId,
};

const PartitionKeyContext = struct {
    pub fn hash(self: @This(), key: PartitionKey) u64 {
        _ = self;
        var hasher = std.hash_map.HashMap([]const u8, void, std.hash_map.StringContext, std.hash_map.default_max_load_percentage).StringContext{};
        const topic_hash = hasher.hash(key.topic);
        return topic_hash ^ std.hash_map.hashInt(key.partition);
    }

    pub fn eql(self: @This(), a: PartitionKey, b: PartitionKey) bool {
        _ = self;
        return std.mem.eql(u8, a.topic, b.topic) and a.partition == b.partition;
    }
};
