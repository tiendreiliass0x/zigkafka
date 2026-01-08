# Claude AI Context for ZigKafka

This file provides context for Claude AI assistants working on the ZigKafka codebase.

## Project Overview

**ZigKafka** is a distributed streaming platform implementation in Zig, inspired by Apache Kafka. It's designed to be a high-performance, memory-safe alternative to traditional message brokers.

## Current Development Status

### ✅ Implemented
- **Storage Engine** (`src/storage/log.zig`): Segmented log with binary format and sparse indexing
- **Type Definitions** (`src/common/types.zig`): Message, topic, and partition types
- **Error Handling** (`src/common/error.zig`): Comprehensive error set
- **Config** (`src/common/config.zig`): Configuration structures (basic)

### 🚧 In Progress / TODO
- **Broker Logic** (`src/broker/`): Topic and partition managers (stub implementations)
- **Network Layer** (`src/network/`): Empty - needs protocol implementation
- **Producer Client** (`src/producer/`): Empty - needs client implementation
- **Consumer Client** (`src/consumer/`): Empty - needs client implementation
- **Main Entry Point** (`src/main.zig`): Missing - needs CLI and broker startup
- **Examples** (`examples/`): Directory exists but empty

## Key Architectural Decisions

### Storage Layer
- **Segmented Logs**: Each partition has multiple immutable segments (similar to Kafka)
- **Binary Format**: Compact binary serialization for messages
- **Sparse Index**: Only stores offset-to-position mappings, not message data
- **Read Cache**: In-memory cache for recent reads to avoid allocation management complexity

### Memory Management
- **Zig 0.15 Compatibility**: Uses `ArrayListUnmanaged` instead of `ArrayList` to avoid redundant allocator storage
- **Owned vs Borrowed**: Be careful with `[]const u8` slices - document ownership clearly
- **Error Paths**: Always clean up allocated resources in error paths

### File Structure Conventions
```
src/
├── broker/       - Broker-level logic (topic/partition management)
├── storage/      - Persistent storage (log segments)
├── common/       - Shared types, errors, config
├── network/      - Network protocol handling
├── producer/     - Producer client implementation
└── consumer/     - Consumer client implementation
```

## Important Zig 0.15 API Changes

### Critical: Use ArrayListUnmanaged
```zig
// ❌ OLD (deprecated in 0.15)
var list = std.ArrayList(u32).init(allocator);
try list.append(item);
defer list.deinit();

// ✅ NEW (correct for 0.15)
var list = std.ArrayListUnmanaged(u32){};
try list.append(allocator, item);
defer list.deinit(allocator);
```

### Module-Based Build System
The `build.zig` uses the new module-based API:
```zig
const mod = b.createModule(.{
    .root_source_file = b.path("src/main.zig"),
    .target = target,
    .optimize = optimize,
});
const exe = b.addExecutable(.{
    .name = "binary",
    .root_module = mod,
});
```

## Common Workflows

### Adding New Features
1. Create implementation file in appropriate `src/` subdirectory
2. Add tests to `tests/` directory
3. Update `build.zig` if new executable/library is needed
4. Update README.md with usage examples
5. Run tests: `zig build test` or `zig test src/file.zig`

### Testing
```bash
# Run all tests
zig build test

# Test specific file
zig test src/storage/log.zig

# Verbose output with stack traces
zig test -freference-trace src/storage/log.zig
```

### Running the Application
```bash
# Build and run broker
zig build run

# Build specific binary
zig build zigkafka-broker
./zig-out/bin/zigkafka-broker
```

## Known Issues & Technical Debt

### Storage Layer (`src/storage/log.zig`)
1. **Zig 0.15 Compatibility**: Lines 14, 24, 34, 140, 212 still use deprecated `std.ArrayList.init(allocator)` - needs migration to `ArrayListUnmanaged`
2. **Error Handling**: Missing `defer` cleanup in `LogSegment.init()` if second `createFile` fails
3. **No Tests**: Only compilation test exists in `tests/storage_log_test.zig`
4. **Concurrent Safety**: No locks for concurrent append/read operations
5. **Corruption Recovery**: Index rebuild doesn't validate data integrity

### Build System
- `build.zig` references non-existent `src/main.zig`, `examples/*.zig` files
- Cannot build or run tests until these files exist

### Missing Functionality
- No network protocol (wire format, request/response handling)
- No producer/consumer APIs
- No main entry point or CLI
- No configuration file parsing
- No metrics/monitoring

## When Helping with This Project

### Priority Areas
1. **Fix Zig 0.15 Compatibility**: Update `ArrayList` to `ArrayListUnmanaged` in log.zig
2. **Add Tests**: Implement comprehensive tests for storage layer
3. **Create Main Entry Point**: Build minimal runnable broker
4. **Implement Network Layer**: Basic request/response protocol

### Code Style Guidelines
- Follow official Zig style guide
- Use explicit error handling (`try`, `catch`, `errdefer`)
- Document public APIs
- Prefer `ArrayListUnmanaged` for memory efficiency
- Use `defer` for cleanup (files, memory, locks)
- Test error paths thoroughly

### File Import Patterns
```zig
// Import from project modules
const types = @import("../common/types.zig");
const errors = @import("../common/error.zig");

// Import std library
const std = @import("std");
const Allocator = std.mem.Allocator;
```

### Error Handling Pattern
```zig
pub fn someFunction(allocator: Allocator) !ReturnType {
    // Acquire resources
    const file = try std.fs.cwd().createFile(path, .{});
    errdefer file.close(); // Cleanup on error

    const data = try allocator.alloc(u8, size);
    errdefer allocator.free(data);

    // ... do work ...

    return result;
}
```

## Testing Strategy

### Current Tests
- `tests/storage_log_test.zig`: Only has compilation test

### Needed Tests
1. **Log Storage**:
   - Basic append/read operations
   - Segment rolling
   - Offset range validation
   - Corrupted log recovery
   - Concurrent append/read
   - Index rebuild accuracy

2. **Broker Logic** (when implemented):
   - Topic creation/deletion
   - Partition management
   - Message routing

3. **Integration Tests**:
   - End-to-end producer → broker → consumer flow
   - Multiple partitions
   - Persistence across restarts

## Performance Considerations

- **Memory**: Use `ArrayListUnmanaged` to avoid storing allocator pointer per container
- **I/O**: Sparse indexing minimizes RAM usage while enabling fast random access
- **Caching**: Read cache reduces allocations for repeated reads
- **Batching**: Future: implement batch append/read for throughput

## Build Configuration Details

### Current `build.zig` Structure
- Creates 3 executables: `zigkafka-broker`, `producer-example`, `consumer-example`
- All use shared module configuration
- Test step configured but fails due to missing `src/main.zig`

### Module Dependencies
- `broker/` → `storage/`, `common/`
- `storage/` → `common/`
- `producer/` → `common/`, `network/`
- `consumer/` → `common/`, `network/`

## Debugging Tips

### Common Issues
1. **"import of file outside module path"**: Use `zig build test` instead of `zig test file.zig`
2. **"ArrayList.init not found"**: Update to `ArrayListUnmanaged` for Zig 0.15
3. **Memory leaks**: Use `std.testing.allocator` in tests for leak detection
4. **File not found**: Ensure `src/main.zig` exists before running `zig build`

### Useful Commands
```bash
# Check Zig version
zig version

# Build with debug info
zig build -Doptimize=Debug

# Run with valgrind (memory debugging)
zig build && valgrind ./zig-out/bin/zigkafka-broker

# Format code
zig fmt src/
```

## Future Architecture Considerations

### Scalability
- Multi-threaded append support with locks
- Concurrent reads with lock-free access
- Connection pooling
- Backpressure handling

### Features to Add
- Compression (GZIP, Snappy, LZ4)
- Replication (leader + followers)
- Consumer group coordination
- Transactional writes
- Exactly-once semantics
- Schema registry integration
- Admin API (topic management, config updates)
- Metrics (Prometheus, OpenTelemetry)

## Contact & Documentation

- Main Documentation: See `README.md`
- Issue Tracking: GitHub Issues
- Zig Documentation: https://ziglang.org/documentation/master/
- Kafka Reference: https://kafka.apache.org/documentation/

## Notes for Claude

When working on this project:
1. **Always** check Zig version compatibility (target 0.15+)
2. **Prefer** `ArrayListUnmanaged` over `ArrayList`
3. **Test** error paths thoroughly
4. **Document** ownership of string slices
5. **Use** proper cleanup with `defer` and `errdefer`
6. **Update** README.md when adding public APIs
7. **Add** tests for all new functionality

### Quick Reference
- Allocator: `std.mem.Allocator`
- Unmanaged list: `std.ArrayListUnmanaged(T)`
- File I/O: `std.fs.cwd().openFile()`, `createFile()`
- Binary format: Little-endian (`writeInt(u64, value, .little)`)
- Errors: `try`, `catch`, `errdefer`
