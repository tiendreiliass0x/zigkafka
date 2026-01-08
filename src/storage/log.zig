const std = @import("std");
const types = @import("../common/types.zig");
const errors = @import("../common/error.zig");

const Message = types.Message;
const Offset = types.Offset;
const ZigKafkaError = errors.ZigKafkaError;

fn readIntLE(r: *std.Io.Reader, comptime T: type) !T {
    var buf: [@divExact(@typeInfo(T).int.bits, 8)]u8 = undefined;
    try r.readSliceAll(buf[0..]);
    return std.mem.readInt(T, &buf, .little);
}

fn writeIntLE(w: *std.Io.Writer, comptime T: type, value: T) !void {
    var buf: [@divExact(@typeInfo(T).int.bits, 8)]u8 = undefined;
    std.mem.writeInt(T, &buf, value, .little);
    try w.writeAll(buf[0..]);
}

pub const Log = struct {
    allocator: std.mem.Allocator,
    base_dir: []const u8,
    topic: []const u8,
    partition: u32,
    segments: std.ArrayListUnmanaged(LogSegment),
    active_segment_idx: ?usize,
    next_offset: Offset,
    // Cache for the most recent read() result so callers don't need to manage memory.
    // NOTE: The returned slice becomes invalid after the next read() or deinit().
    read_cache: std.ArrayListUnmanaged(Message),
    // Optional segment rolling threshold (bytes). If null, segments never roll.
    max_segment_bytes: ?u64,

    pub fn init(allocator: std.mem.Allocator, base_dir: []const u8, topic: []const u8, partition: u32) !Log {
        var log = Log{
            .allocator = allocator,
            .base_dir = try allocator.dupe(u8, base_dir),
            .topic = try allocator.dupe(u8, topic),
            .partition = partition,
            .segments = .{},
            .active_segment_idx = null,
            .next_offset = 0,
            .read_cache = .{},
            .max_segment_bytes = null,
        };
        errdefer log.deinit();

        try log.loadExistingSegments();
        if (log.active_segment_idx == null) {
            try log.createNewSegment();
        }

        return log;
    }

    pub fn deinit(self: *Log) void {
        self.clearReadCache();
        self.read_cache.deinit(self.allocator);
        for (self.segments.items) |*segment| {
            segment.deinit();
        }
        self.segments.deinit(self.allocator);
        self.allocator.free(self.base_dir);
        self.allocator.free(self.topic);
    }

    pub fn setMaxSegmentBytes(self: *Log, max_bytes: ?u64) void {
        self.max_segment_bytes = max_bytes;
    }

    pub fn append(self: *Log, message: *Message) !Offset {
        if (self.active_segment_idx == null) {
            try self.createNewSegment();
        }

        const offset = self.next_offset;
        message.offset = offset;

        const idx = self.active_segment_idx orelse return ZigKafkaError.InternalError;
        var segment = &self.segments.items[idx];

        if (self.max_segment_bytes) |max_bytes| {
            if (try segment.sizeBytes() >= max_bytes) {
                try self.createNewSegment();
                const new_idx = self.active_segment_idx orelse return ZigKafkaError.InternalError;
                segment = &self.segments.items[new_idx];
            }
        }

        try segment.append(message);
        self.next_offset += 1;
        return offset;
    }

    pub fn read(self: *Log, offset: Offset, max_bytes: u32) ![]Message {
        self.clearReadCache();

        const seg_idx = self.findSegmentIndex(offset) orelse return ZigKafkaError.OffsetOutOfRange;
        var segment = &self.segments.items[seg_idx];
        try segment.readInto(self.allocator, offset, max_bytes, &self.read_cache);
        return self.read_cache.items;
    }

    pub fn getHighWatermark(self: *Log) Offset {
        return self.next_offset;
    }

    fn clearReadCache(self: *Log) void {
        for (self.read_cache.items) |*msg| {
            msg.deinit(self.allocator);
        }
        self.read_cache.clearRetainingCapacity();
    }

    fn findSegmentIndex(self: *Log, offset: Offset) ?usize {
        var lo: usize = 0;
        var hi: usize = self.segments.items.len;

        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const seg = &self.segments.items[mid];

            if (offset < seg.base_offset) {
                hi = mid;
            } else if (offset >= seg.next_offset) {
                lo = mid + 1;
            } else {
                return mid;
            }
        }

        return null;
    }

    fn loadExistingSegments(self: *Log) !void {
        const log_dir = try std.fmt.allocPrint(self.allocator, "{s}/{s}-{d}", .{ self.base_dir, self.topic, self.partition });
        defer self.allocator.free(log_dir);

        std.fs.cwd().makeDir(log_dir) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => return err,
        };

        var dir = std.fs.cwd().openDir(log_dir, .{ .iterate = true }) catch |err| switch (err) {
            error.FileNotFound => return, // directory doesn't exist yet
            else => return err,
        };
        defer dir.close();

        var offsets: std.ArrayListUnmanaged(Offset) = .{};
        defer offsets.deinit(self.allocator);

        var it = dir.iterate();
        while (try it.next()) |entry| {
            if (entry.kind != .file) continue;
            if (!std.mem.endsWith(u8, entry.name, ".log")) continue;

            const base_str = entry.name[0 .. entry.name.len - ".log".len];
            const base_off = std.fmt.parseInt(Offset, base_str, 10) catch continue;
            try offsets.append(self.allocator, base_off);
        }

        if (offsets.items.len == 0) return;

        std.sort.heap(Offset, offsets.items, {}, comptime std.sort.asc(Offset));

        // Build segments in order and replay their log files into memory.
        for (offsets.items) |base_off| {
            const seg = try LogSegment.openExisting(self.allocator, self.base_dir, self.topic, self.partition, base_off);
            try self.segments.append(self.allocator, seg);
        }

        // Update next_offset / active segment
        var max_next: Offset = 0;
        for (self.segments.items) |*segment| {
            if (segment.next_offset > max_next) max_next = segment.next_offset;
        }
        self.next_offset = max_next;
        self.active_segment_idx = self.segments.items.len - 1;
    }

    fn createNewSegment(self: *Log) !void {
        const base_offset = self.next_offset;
        const segment = try LogSegment.init(self.allocator, self.base_dir, self.topic, self.partition, base_offset);

        try self.segments.append(self.allocator, segment);
        self.active_segment_idx = self.segments.items.len - 1;
    }
};

pub const LogSegment = struct {
    allocator: std.mem.Allocator,
    base_offset: Offset,
    next_offset: Offset,
    log_file: ?std.fs.File,
    index_file: ?std.fs.File,
    file_path: []const u8,
    // Offset -> file position index (positions of records in the .log file).
    // In-memory, this is 8 bytes per message and avoids storing message payloads in RAM.
    record_positions: std.ArrayListUnmanaged(u64),

    pub fn openExisting(allocator: std.mem.Allocator, base_dir: []const u8, topic: []const u8, partition: u32, base_offset: Offset) !LogSegment {
        const file_path = try std.fmt.allocPrint(allocator, "{s}/{s}-{d}/{d:0>20}.log", .{ base_dir, topic, partition, base_offset });
        const index_path = try std.fmt.allocPrint(allocator, "{s}/{s}-{d}/{d:0>20}.index", .{ base_dir, topic, partition, base_offset });
        defer allocator.free(index_path);
        errdefer allocator.free(file_path);

        // Create/truncate the index file; we'll rebuild it from the log file on startup.
        const index_file = try std.fs.cwd().createFile(index_path, .{ .read = true, .truncate = true });
        errdefer index_file.close();

        const log_file = std.fs.cwd().openFile(file_path, .{ .mode = .read_write }) catch |err| switch (err) {
            error.FileNotFound => return ZigKafkaError.FileNotFound,
            else => return err,
        };

        var seg = LogSegment{
            .allocator = allocator,
            .base_offset = base_offset,
            .next_offset = base_offset,
            .log_file = log_file,
            .index_file = index_file,
            .file_path = file_path,
            .record_positions = .{},
        };

        try seg.rebuildIndexFromLogFile();
        return seg;
    }

    pub fn init(allocator: std.mem.Allocator, base_dir: []const u8, topic: []const u8, partition: u32, base_offset: Offset) !LogSegment {
        const file_path = try std.fmt.allocPrint(allocator, "{s}/{s}-{d}/{d:0>20}.log", .{ base_dir, topic, partition, base_offset });
        const index_path = try std.fmt.allocPrint(allocator, "{s}/{s}-{d}/{d:0>20}.index", .{ base_dir, topic, partition, base_offset });
        defer allocator.free(index_path);
        errdefer allocator.free(file_path);

        // Ensure directory exists
        const dir_path = try std.fmt.allocPrint(allocator, "{s}/{s}-{d}", .{ base_dir, topic, partition });
        defer allocator.free(dir_path);

        std.fs.cwd().makeDir(dir_path) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            else => return err,
        };

        const log_file = try std.fs.cwd().createFile(file_path, .{ .read = true, .truncate = false });
        errdefer log_file.close();
        const index_file = try std.fs.cwd().createFile(index_path, .{ .read = true, .truncate = false });
        errdefer index_file.close();

        return LogSegment{
            .allocator = allocator,
            .base_offset = base_offset,
            .next_offset = base_offset,
            .log_file = log_file,
            .index_file = index_file,
            .file_path = file_path,
            .record_positions = .{},
        };
    }

    pub fn deinit(self: *LogSegment) void {
        if (self.log_file) |file| {
            file.close();
        }
        if (self.index_file) |file| {
            file.close();
        }
        self.allocator.free(self.file_path);
        self.record_positions.deinit(self.allocator);
    }

    pub fn append(self: *LogSegment, message: *Message) !void {
        if (self.log_file) |file| {
            const record_pos = (try file.stat()).size;
            var wbuf: [4096]u8 = undefined;
            var w = std.fs.File.Writer.init(file, &wbuf);
            try w.seekTo(record_pos);
            try self.writeMessageToWriter(&w.interface, message);
            try w.interface.flush();
            try self.record_positions.append(self.allocator, record_pos);
            if (self.index_file) |idx_file| {
                const idx_pos = (try idx_file.stat()).size;
                var idx_wbuf: [256]u8 = undefined;
                var idx_w = std.fs.File.Writer.init(idx_file, &idx_wbuf);
                try idx_w.seekTo(idx_pos);
                try writeIntLE(&idx_w.interface, u64, message.offset);
                try writeIntLE(&idx_w.interface, u64, record_pos);
                try idx_w.interface.flush();
            }
        }
        self.next_offset += 1;
    }

    pub fn sizeBytes(self: *LogSegment) !u64 {
        if (self.log_file) |file| {
            return (try file.stat()).size;
        }
        return 0;
    }

    fn writeMessageToWriter(self: *LogSegment, w: *std.Io.Writer, message: *Message) !void {
        _ = self;

        // Simple binary format: [offset][timestamp][key_len][key][value_len][value]
        try writeIntLE(w, u64, message.offset);
        try writeIntLE(w, i64, message.timestamp);

        if (message.key) |key| {
            try writeIntLE(w, u32, @intCast(key.len));
            try w.writeAll(key);
        } else {
            try writeIntLE(w, u32, 0);
        }

        try writeIntLE(w, u32, @intCast(message.value.len));
        try w.writeAll(message.value);
    }

    pub fn readInto(self: *LogSegment, allocator: std.mem.Allocator, offset: Offset, max_bytes: u32, out: *std.ArrayListUnmanaged(Message)) !void {
        if (offset < self.base_offset or offset >= self.next_offset) {
            return ZigKafkaError.OffsetOutOfRange;
        }
        const file = self.log_file orelse return ZigKafkaError.InternalError;

        const start_idx: usize = @intCast(offset - self.base_offset);
        if (start_idx >= self.record_positions.items.len) {
            return ZigKafkaError.OffsetOutOfRange;
        }

        var rbuf: [4096]u8 = undefined;
        var r = std.fs.File.Reader.init(file, &rbuf);
        try r.seekTo(self.record_positions.items[start_idx]);

        var bytes_read: u64 = 0;
        const max_b: u64 = @intCast(max_bytes);

        while (true) {
            if (max_bytes != 0 and bytes_read >= max_b) break;

            const off = readIntLE(&r.interface, u64) catch |err| switch (err) {
                error.EndOfStream => break,
                else => return err,
            };

            const ts = readIntLE(&r.interface, i64) catch |err| switch (err) {
                error.EndOfStream => return ZigKafkaError.CorruptedLog,
                else => return err,
            };

            const key_len = readIntLE(&r.interface, u32) catch |err| switch (err) {
                error.EndOfStream => return ZigKafkaError.CorruptedLog,
                else => return err,
            };

            var owned_key: ?[]u8 = null;
            if (key_len != 0) {
                const k = try allocator.alloc(u8, @intCast(key_len));
                errdefer allocator.free(k);
                r.interface.readSliceAll(k) catch |err| switch (err) {
                    error.EndOfStream => return ZigKafkaError.CorruptedLog,
                    else => return err,
                };
                owned_key = k;
            }

            const val_len = readIntLE(&r.interface, u32) catch |err| switch (err) {
                error.EndOfStream => return ZigKafkaError.CorruptedLog,
                else => return err,
            };

            const v = try allocator.alloc(u8, @intCast(val_len));
            errdefer allocator.free(v);
            r.interface.readSliceAll(v) catch |err| switch (err) {
                error.EndOfStream => return ZigKafkaError.CorruptedLog,
                else => return err,
            };

            try out.append(allocator, Message{
                .id = off,
                .key = owned_key,
                .value = v,
                .timestamp = ts,
                .offset = off,
            });

            // Approximate bytes read: fixed headers + payloads.
            bytes_read += 8 + 8 + 4 + @as(u64, key_len) + 4 + @as(u64, val_len);

            // If we read past the end of this segment's offset range, stop (defensive).
            if (off + 1 >= self.next_offset) break;
        }
    }

    fn rebuildIndexFromLogFile(self: *LogSegment) !void {
        const file = self.log_file orelse return ZigKafkaError.InternalError;

        if (self.index_file) |idx_file| {
            try idx_file.setEndPos(0);
            try idx_file.seekTo(0);
        }

        self.record_positions.clearRetainingCapacity();
        var rbuf: [4096]u8 = undefined;
        var r = std.fs.File.Reader.init(file, &rbuf);
        try r.seekTo(0);
        var iwbuf: [256]u8 = undefined;
        var iw = if (self.index_file) |idx_file| std.fs.File.Writer.init(idx_file, &iwbuf) else null;

        while (true) {
            const record_pos = r.logicalPos();
            const off = readIntLE(&r.interface, u64) catch |err| switch (err) {
                error.EndOfStream => break,
                else => return err,
            };

            _ = readIntLE(&r.interface, i64) catch |err| switch (err) {
                error.EndOfStream => return ZigKafkaError.CorruptedLog,
                else => return err,
            };

            const key_len = readIntLE(&r.interface, u32) catch |err| switch (err) {
                error.EndOfStream => return ZigKafkaError.CorruptedLog,
                else => return err,
            };

            try r.interface.discardAll(@intCast(key_len));

            const val_len = readIntLE(&r.interface, u32) catch |err| switch (err) {
                error.EndOfStream => return ZigKafkaError.CorruptedLog,
                else => return err,
            };

            try r.interface.discardAll(@intCast(val_len));

            try self.record_positions.append(self.allocator, record_pos);
            if (iw) |*w| {
                try writeIntLE(&w.interface, u64, off);
                try writeIntLE(&w.interface, u64, record_pos);
            }

            self.next_offset = @max(self.next_offset, off + 1);
        }

        if (iw) |*w| {
            try w.interface.flush();
        }
    }
};
