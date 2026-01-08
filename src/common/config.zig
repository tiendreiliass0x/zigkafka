const std = @import("std");

pub const BrokerConfig = struct {
    broker_id: u32 = 0,
    host: []const u8 = "localhost",
    port: u16 = 9092,
    log_dir: []const u8 = "./kafka-logs",
    
    // Log configuration
    log_retention_ms: u64 = 7 * 24 * 60 * 60 * 1000, // 7 days
    log_segment_bytes: u64 = 1024 * 1024 * 1024, // 1GB
    log_flush_interval_ms: u64 = 10000, // 10 seconds
    
    // Network configuration
    socket_send_buffer_bytes: u32 = 102400,
    socket_receive_buffer_bytes: u32 = 102400,
    socket_request_max_bytes: u32 = 104857600, // 100MB
    
    // Replication
    default_replication_factor: u16 = 1,
    min_in_sync_replicas: u16 = 1,
    
    pub fn init() BrokerConfig {
        return BrokerConfig{};
    }
    
    pub fn loadFromFile(allocator: std.mem.Allocator, path: []const u8) !BrokerConfig {
        _ = allocator;
        _ = path;
        // TODO: Implement config file parsing
        return BrokerConfig.init();
    }
};

pub const ProducerConfig = struct {
    bootstrap_servers: []const u8 = "localhost:9092",
    acks: u8 = 1, // 0=none, 1=leader, -1=all
    retries: u32 = 0,
    batch_size: u32 = 16384,
    linger_ms: u32 = 0,
    buffer_memory: u64 = 33554432, // 32MB
    compression_type: CompressionType = .none,
    request_timeout_ms: u32 = 30000,
    
    pub fn init() ProducerConfig {
        return ProducerConfig{};
    }
};

pub const ConsumerConfig = struct {
    bootstrap_servers: []const u8 = "localhost:9092",
    group_id: ?[]const u8 = null,
    client_id: []const u8 = "zigkafka-consumer",
    auto_offset_reset: OffsetReset = .latest,
    enable_auto_commit: bool = true,
    auto_commit_interval_ms: u32 = 5000,
    session_timeout_ms: u32 = 10000,
    heartbeat_interval_ms: u32 = 3000,
    max_poll_records: u32 = 500,
    fetch_min_bytes: u32 = 1,
    fetch_max_wait_ms: u32 = 500,
    
    pub fn init() ConsumerConfig {
        return ConsumerConfig{};
    }
};

pub const CompressionType = enum {
    none,
    gzip,
    snappy,
    lz4,
    zstd,
};

pub const OffsetReset = enum {
    earliest,
    latest,
    none,
};