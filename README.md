# ZigKafka

A distributed streaming platform implementation in Zig, inspired by Apache Kafka.

## Overview

ZigKafka is a high-performance message broker designed for real-time data streaming. It provides a Kafka-like API for building real-time data pipelines and streaming applications with minimal dependencies and zero-cost abstractions.

## Features

- **High Performance**: Written in Zig for optimal memory safety and performance
- **Durable Storage**: Segmented log files with sparse indexing for efficient reads
- **Offset Management**: Sequential message offsets for reliable consumption
- **Topic & Partition Support**: Multi-partition topics for parallel processing
- **Zero Dependencies**: No external runtime dependencies beyond the Zig standard library

## Project Structure

```
zigkafka/
├── src/
│   ├── broker/          # Broker implementation
│   │   ├── topic_manager.zig
│   │   └── partition_manager.zig
│   ├── storage/         # Log storage engine
│   │   └── log.zig
│   ├── common/          # Shared types and errors
│   │   ├── types.zig
│   │   ├── error.zig
│   │   └── config.zig
│   ├── network/         # Network layer (TODO)
│   ├── producer/        # Producer implementation (TODO)
│   └── consumer/        # Consumer implementation (TODO)
├── tests/               # Unit and integration tests
│   └── storage_log_test.zig
└── build.zig           # Build configuration
```

## Building

### Prerequisites

- Zig 0.15.0 or later

### Installation

```bash
# Clone the repository
git clone <repository-url>
cd zigkafka

# Build all targets
zig build

# Build specific targets
zig build zigkafka-broker
zig build producer-example
zig build consumer-example

# Run tests
zig build test
```

## Usage

### Running the Broker

```bash
# Start the broker with default settings
zig build run

# Start with custom configuration (when implemented)
zig run src/main.zig -- --config path/to/config.toml
```

### Producer Example

```zig
const std = @import("std");
const types = @import("zigkafka/common/types.zig");

pub fn main() !void {
    var gpa = std.heap.GeneralPurposeAllocator(.{}){};
    defer _ = gpa.deinit();
    const allocator = gpa.allocator();

    // Create a message
    const message = try types.Message.init(
        allocator,
        "my-key",  // optional key
        "hello world"  // value
    );
    defer message.deinit(allocator);

    // TODO: Send to broker
    // try producer.send("my-topic", message);
}
```

### Consumer Example

```zig
const std = @import("std");
const types = @import("zigkafka/common/types.zig");

pub fn main() !void {
    var gpa = std.heap.GeneralPurposeAllocator(.{}){};
    defer _ = gpa.deinit();
    const allocator = gpa.allocator();

    // TODO: Subscribe to topic
    // try consumer.subscribe("my-topic");

    // TODO: Poll for messages
    // while (true) {
    //     const records = try consumer.poll(100);
    //     for (records) |record| {
    //         std.debug.print("Received: {s}\n", .{record.value});
    //     }
    // }
}
```

## Architecture

### Storage Engine

The storage layer uses a segmented log architecture similar to Apache Kafka:

- **Log Segments**: Each partition consists of multiple immutable log segments
- **Binary Format**: Efficient binary serialization of messages
- **Sparse Index**: Offset-to-position mapping for fast random access
- **Rolling**: Automatic segment creation based on size thresholds

### Log Format

```
Record:
├── offset: u64 (8 bytes)
├── timestamp: i64 (8 bytes)
├── key_len: u32 (4 bytes)
├── key: [u8] (key_len bytes, optional)
├── value_len: u32 (4 bytes)
└── value: [u8] (value_len bytes)

Index:
├── offset: u64 (8 bytes)
└── file_position: u64 (8 bytes)
```

### Message Flow

```
Producer → [Broker] → Storage Engine (Log)
                        ↓
                   Partition 0
                   Partition 1
                        ↓
                   Consumer Groups
```

## Configuration

### Log Storage

```zig
var log = try Log.init(allocator, "/data", "my-topic", 0);
defer log.deinit();

// Configure segment rolling (optional)
log.setMaxSegmentBytes(1_000_000_000); // 1GB segments

// Append messages
const offset = try log.append(&message);
std.debug.print("Appended at offset: {d}\n", .{offset});

// Read messages
const messages = try log.read(start_offset, max_bytes);
defer {
    for (messages) |*msg| {
        msg.deinit(allocator);
    }
}
```

## Error Handling

All operations return Zig's error union types. Common errors:

- `ZigKafkaError.TopicNotFound` - Topic does not exist
- `ZigKafkaError.OffsetOutOfRange` - Requested offset not in log
- `ZigKafkaError.CorruptedLog` - Log file corruption detected
- `ZigKafkaError.DiskFull` - No space left on device

## Development

### Running Tests

```bash
# Run all tests
zig build test

# Run specific test file
zig test src/storage/log.zig

# Run with verbose output
zig test -freference-trace src/storage/log.zig
```

### Code Style

- Follow Zig's official style guide
- Use `ArrayListUnmanaged` instead of `ArrayList` for Zig 0.15+
- Document all public APIs with comments
- Use explicit error handling with `try` and `catch`

### Adding Features

1. Implement the feature in appropriate module
2. Add unit tests in `tests/` directory
3. Update documentation in README
4. Ensure all tests pass: `zig build test`

## Roadmap

- [ ] Network protocol implementation
- [ ] Producer and consumer clients
- [ ] Consumer group coordination
- [ ] Replication support
- [ ] Compression (GZIP, Snappy)
- [ ] Authentication and authorization
- [ ] Admin API for topic management
- [ ] Metrics and monitoring
- [ ] Configuration file support

## Contributing

Contributions are welcome! Please follow these guidelines:

1. Fork the repository
2. Create a feature branch
3. Write tests for new functionality
4. Ensure all tests pass
5. Submit a pull request

## License

[Specify your license here]

## Acknowledgments

- Inspired by [Apache Kafka](https://kafka.apache.org/)
- Built with [Zig](https://ziglang.org/)

## Performance Considerations

- **Memory**: Uses unmanaged containers to avoid redundant allocator storage
- **I/O**: Sparse indexing minimizes memory usage while enabling fast random access
- **Concurrency**: Designed for eventual multi-threaded support

## Support

For issues, questions, or contributions, please visit:
- GitHub Issues: [repository-url]/issues
- Documentation: [repository-url]/wiki
