const std = @import("std");

pub const TopicName = []const u8;
pub const PartitionId = u32;
pub const Offset = u64;
pub const MessageId = u64;

pub const Message = struct {
    id: MessageId,
    key: ?[]const u8,
    value: []const u8,
    timestamp: i64,
    offset: Offset,

    pub fn init(allocator: std.mem.Allocator, key: ?[]const u8, value: []const u8) !Message {
        const timestamp = std.time.milliTimestamp();
        const owned_key = if (key) |k| try allocator.dupe(u8, k) else null;
        const owned_value = try allocator.dupe(u8, value);
        
        return Message{
            .id = @intCast(timestamp), // Simple ID generation
            .key = owned_key,
            .value = owned_value,
            .timestamp = timestamp,
            .offset = 0, // Will be set by partition
        };
    }

    pub fn deinit(self: *Message, allocator: std.mem.Allocator) void {
        if (self.key) |key| {
            allocator.free(key);
        }
        allocator.free(self.value);
    }
};

pub const TopicPartition = struct {
    topic: TopicName,
    partition: PartitionId,

    pub fn init(topic: TopicName, partition: PartitionId) TopicPartition {
        return TopicPartition{
            .topic = topic,
            .partition = partition,
        };
    }
};

pub const ProducerRecord = struct {
    topic: TopicName,
    partition: ?PartitionId,
    key: ?[]const u8,
    value: []const u8,
};

pub const ConsumerRecord = struct {
    topic: TopicName,
    partition: PartitionId,
    offset: Offset,
    key: ?[]const u8,
    value: []const u8,
    timestamp: i64,
};

pub const TopicMetadata = struct {
    name: TopicName, // Points to string owned by Topic - caller must not use after topic deletion
    partition_count: u32,
    replication_factor: u16,
    created_at: i64,
    
    // Helper to create owned copy for safe usage
    pub fn toOwned(self: TopicMetadata, allocator: std.mem.Allocator) !OwnedTopicMetadata {
        return OwnedTopicMetadata{
            .name = try allocator.dupe(u8, self.name),
            .partition_count = self.partition_count,
            .replication_factor = self.replication_factor,
            .created_at = self.created_at,
        };
    }
};

pub const OwnedTopicMetadata = struct {
    name: []u8, // Owned by this struct
    partition_count: u32,
    replication_factor: u16,
    created_at: i64,
    
    pub fn deinit(self: *OwnedTopicMetadata, allocator: std.mem.Allocator) void {
        allocator.free(self.name);
    }
};

pub const PartitionMetadata = struct {
    id: PartitionId,
    leader: ?u32, // broker id
    replicas: []u32,
    in_sync_replicas: []u32,
    high_watermark: Offset,
    log_start_offset: Offset,
};