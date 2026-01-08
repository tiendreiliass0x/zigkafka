const std = @import("std");
const types = @import("../common/types.zig");
const errors = @import("../common/error.zig");
const PartitionManager = @import("partition_manager.zig").PartitionManager;

const TopicName = types.TopicName;
const TopicMetadata = types.TopicMetadata;
const OwnedTopicMetadata = types.OwnedTopicMetadata;
const ZigKafkaError = errors.ZigKafkaError;

pub const TopicConfig = struct {
    partition_count: u32 = 1,
    replication_factor: u16 = 1,
    retention_ms: u64 = 7 * 24 * 60 * 60 * 1000, // 7 days
    segment_bytes: u64 = 1024 * 1024 * 1024, // 1GB
};

pub const Topic = struct {
    name: []const u8,
    partition_count: u32,
    replication_factor: u16,
    created_at: i64,
    config: TopicConfig,
    round_robin_counter: std.atomic.Value(u64), // For round-robin partitioning

    pub fn init(allocator: std.mem.Allocator, name: TopicName, config: TopicConfig) !Topic {
        return Topic{
            .name = try allocator.dupe(u8, name),
            .partition_count = config.partition_count,
            .replication_factor = config.replication_factor,
            .created_at = std.time.milliTimestamp(),
            .config = config,
            .round_robin_counter = std.atomic.Value(u64).init(0),
        };
    }

    pub fn deinit(self: *Topic, allocator: std.mem.Allocator) void {
        allocator.free(self.name);
    }

    pub fn toMetadata(self: *const Topic) TopicMetadata {
        return TopicMetadata{
            .name = self.name,
            .partition_count = self.partition_count,
            .replication_factor = self.replication_factor,
            .created_at = self.created_at,
        };
    }

    pub fn selectPartition(self: *Topic, key: ?[]const u8) u32 {
        if (key) |k| {
            // Hash-based partitioning for keyed messages
            const hash_value = std.hash_map.StringContext.hash(.{}, k);
            return @intCast(hash_value % self.partition_count);
        } else {
            // Round-robin for null keys
            const current = self.round_robin_counter.fetchAdd(1, .monotonic);
            return @intCast(current % self.partition_count);
        }
    }
};

pub const TopicManager = struct {
    allocator: std.mem.Allocator,
    topics: std.HashMap([]const u8, Topic, std.hash_map.StringContext, std.hash_map.default_max_load_percentage),
    partition_manager: *PartitionManager,
    mutex: std.Thread.RwLock,

    pub fn init(allocator: std.mem.Allocator, partition_manager: *PartitionManager) TopicManager {
        return TopicManager{
            .allocator = allocator,
            .topics = std.HashMap([]const u8, Topic, std.hash_map.StringContext, std.hash_map.default_max_load_percentage).init(allocator),
            .partition_manager = partition_manager,
            .mutex = std.Thread.RwLock{},
        };
    }

    pub fn deinit(self: *TopicManager) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        
        var iterator = self.topics.iterator();
        while (iterator.next()) |entry| {
            var topic = entry.value_ptr;
            topic.deinit(self.allocator);
        }
        self.topics.deinit();
    }

    pub fn createTopic(self: *TopicManager, name: TopicName, config: TopicConfig) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        
        return self.createTopicInternal(name, config);
    }

    pub fn deleteTopic(self: *TopicManager, name: TopicName) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        
        return self.deleteTopicInternal(name);
    }

    // Internal versions that assume the caller holds the lock
    fn createTopicInternal(self: *TopicManager, name: TopicName, config: TopicConfig) !void {
        // Check if topic already exists
        if (self.topics.contains(name)) {
            return ZigKafkaError.TopicAlreadyExists;
        }

        // Create topic
        const topic = try Topic.init(self.allocator, name, config);
        const result = try self.topics.getOrPut(topic.name);
        result.value_ptr.* = topic;

        // Create all partitions for this topic
        var i: u32 = 0;
        while (i < config.partition_count) : (i += 1) {
            self.partition_manager.createPartition(topic.name, i) catch |err| {
                // Rollback: clean up the topic and partitions created so far
                self.deleteTopicInternal(topic.name) catch {};
                return err;
            };
        }
    }

    fn deleteTopicInternal(self: *TopicManager, name: TopicName) !void {
        if (self.topics.fetchRemove(name)) |kv| {
            const topic = kv.value;
            
            // Delete all partitions
            var i: u32 = 0;
            while (i < topic.partition_count) : (i += 1) {
                self.partition_manager.deletePartition(topic.name, i) catch {};
            }
            
            var owned_topic = topic;
            owned_topic.deinit(self.allocator);
        } else {
            return ZigKafkaError.TopicNotFound;
        }
    }

    pub fn getTopic(self: *TopicManager, name: TopicName) !*Topic {
        self.mutex.lockShared();
        defer self.mutex.unlockShared();
        
        if (self.topics.getPtr(name)) |topic| {
            return topic;
        }
        
        return ZigKafkaError.TopicNotFound;
    }

    // Returns metadata views - WARNING: strings point to internal memory
    // Use listTopicsOwned for safe cross-thread usage
    pub fn listTopics(self: *TopicManager, allocator: std.mem.Allocator) ![]TopicMetadata {
        self.mutex.lockShared();
        defer self.mutex.unlockShared();
        
        var result = std.ArrayList(TopicMetadata).init(allocator);
        
        var iterator = self.topics.iterator();
        while (iterator.next()) |entry| {
            try result.append(entry.value_ptr.toMetadata());
        }
        
        return result.toOwnedSlice();
    }

    // Returns owned metadata - safe for cross-thread usage
    pub fn listTopicsOwned(self: *TopicManager, allocator: std.mem.Allocator) ![]OwnedTopicMetadata {
        self.mutex.lockShared();
        defer self.mutex.unlockShared();
        
        var result = std.ArrayList(OwnedTopicMetadata).init(allocator);
        errdefer {
            for (result.items) |*item| {
                item.deinit(allocator);
            }
            result.deinit();
        }
        
        var iterator = self.topics.iterator();
        while (iterator.next()) |entry| {
            const metadata = entry.value_ptr.toMetadata();
            const owned = try metadata.toOwned(allocator);
            try result.append(owned);
        }
        
        return result.toOwnedSlice();
    }

    pub fn topicExists(self: *TopicManager, name: TopicName) bool {
        self.mutex.lockShared();
        defer self.mutex.unlockShared();
        
        return self.topics.contains(name);
    }

    pub fn getPartitionCount(self: *TopicManager, topic: TopicName) !u32 {
        const topic_info = try self.getTopic(topic);
        return topic_info.partition_count;
    }

    // Select partition for a key using the topic's partitioning strategy
    pub fn selectPartition(self: *TopicManager, topic: TopicName, key: ?[]const u8) !u32 {
        const topic_info = try self.getTopic(topic);
        return topic_info.selectPartition(key);
    }
};

// Example safe usage pattern for listTopics
pub fn exampleSafeUsage(topic_manager: *TopicManager, allocator: std.mem.Allocator) !void {
    // Option 1: Use metadata views (fast, but must not outlive the TopicManager)
    {
        const metadata_views = try topic_manager.listTopics(allocator);
        defer allocator.free(metadata_views);
        
        // Use metadata_views immediately - don't store references to the strings
        for (metadata_views) |metadata| {
            std.debug.print("Topic: {s}, Partitions: {d}\n", .{ metadata.name, metadata.partition_count });
        }
        // metadata_views goes out of scope here - safe
    }
    
    // Option 2: Use owned metadata (slower, but safe for long-term storage)
    {
        const owned_metadata = try topic_manager.listTopicsOwned(allocator);
        defer {
            for (owned_metadata) |*metadata| {
                metadata.deinit(allocator);
            }
            allocator.free(owned_metadata);
        }
        
        // owned_metadata is safe to store, pass to other threads, etc.
        for (owned_metadata) |metadata| {
            std.debug.print("Topic: {s}, Partitions: {d}\n", .{ metadata.name, metadata.partition_count });
        }
    }
}