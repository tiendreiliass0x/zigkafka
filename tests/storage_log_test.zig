const std = @import("std");
const Log = @import("../src/storage/log.zig").Log;
const Message = @import("../src/common/types.zig").Message;

fn tmpBaseDir(allocator: std.mem.Allocator, tmp: *std.testing.TmpDir) ![]u8 {
    return std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}", .{tmp.sub_path[0..]});
}

test "storage log compiles" {
    _ = std;
    _ = Log;
}

test "offset validation: empty log and out-of-range reads" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const base_dir = try tmpBaseDir(std.testing.allocator, &tmp);
    defer std.testing.allocator.free(base_dir);

    var log = try Log.init(std.testing.allocator, base_dir, "topic", 0);
    defer log.deinit();

    try std.testing.expectError(error.OffsetOutOfRange, log.read(0, 0));

    var msg = try Message.init(std.testing.allocator, null, "hello");
    defer msg.deinit(std.testing.allocator);
    _ = try log.append(&msg);

    _ = try log.read(0, 0); // ok
    try std.testing.expectError(error.OffsetOutOfRange, log.read(1, 0));
}

test "index rebuild accuracy: reopen and read from disk" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const base_dir = try tmpBaseDir(std.testing.allocator, &tmp);
    defer std.testing.allocator.free(base_dir);

    {
        var log = try Log.init(std.testing.allocator, base_dir, "topic", 0);
        defer log.deinit();

        var m1 = try Message.init(std.testing.allocator, null, "a");
        defer m1.deinit(std.testing.allocator);
        var m2 = try Message.init(std.testing.allocator, null, "bb");
        defer m2.deinit(std.testing.allocator);
        var m3 = try Message.init(std.testing.allocator, null, "ccc");
        defer m3.deinit(std.testing.allocator);

        _ = try log.append(&m1);
        _ = try log.append(&m2);
        _ = try log.append(&m3);
        try std.testing.expectEqual(@as(u64, 3), log.getHighWatermark());
    }

    // Reopen to force index rebuild from the log file.
    var log2 = try Log.init(std.testing.allocator, base_dir, "topic", 0);
    defer log2.deinit();
    try std.testing.expectEqual(@as(u64, 3), log2.getHighWatermark());

    const read_msgs = try log2.read(0, 0);
    try std.testing.expectEqual(@as(usize, 3), read_msgs.len);
    try std.testing.expectEqualStrings("a", read_msgs[0].value);
    try std.testing.expectEqualStrings("bb", read_msgs[1].value);
    try std.testing.expectEqualStrings("ccc", read_msgs[2].value);
}

test "segment rolling: creates new segments when max bytes exceeded" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const base_dir = try tmpBaseDir(std.testing.allocator, &tmp);
    defer std.testing.allocator.free(base_dir);

    var log = try Log.init(std.testing.allocator, base_dir, "topic", 0);
    defer log.deinit();
    log.setMaxSegmentBytes(1); // force roll before every append after the first

    var m1 = try Message.init(std.testing.allocator, null, "a");
    defer m1.deinit(std.testing.allocator);
    var m2 = try Message.init(std.testing.allocator, null, "b");
    defer m2.deinit(std.testing.allocator);
    var m3 = try Message.init(std.testing.allocator, null, "c");
    defer m3.deinit(std.testing.allocator);

    _ = try log.append(&m1);
    _ = try log.append(&m2);
    _ = try log.append(&m3);

    try std.testing.expectEqual(@as(usize, 3), log.segments.items.len);
}

test "max_bytes truncation: read stops once budget is reached" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const base_dir = try tmpBaseDir(std.testing.allocator, &tmp);
    defer std.testing.allocator.free(base_dir);

    var log = try Log.init(std.testing.allocator, base_dir, "topic", 0);
    defer log.deinit();

    const v1 = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"; // 50 bytes
    const v2 = "yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"; // 50 bytes

    var m1 = try Message.init(std.testing.allocator, null, v1);
    defer m1.deinit(std.testing.allocator);
    var m2 = try Message.init(std.testing.allocator, null, v2);
    defer m2.deinit(std.testing.allocator);

    _ = try log.append(&m1);
    _ = try log.append(&m2);

    // bytes_first = 8(off) + 8(ts) + 4(key_len) + 4(val_len) + 50(value) = 74
    const msgs = try log.read(0, 74);
    try std.testing.expectEqual(@as(usize, 1), msgs.len);
    try std.testing.expectEqualStrings(v1, msgs[0].value);
}

test "corrupted log recovery: truncated record yields CorruptedLog" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const base_dir = try tmpBaseDir(std.testing.allocator, &tmp);
    defer std.testing.allocator.free(base_dir);

    {
        var log = try Log.init(std.testing.allocator, base_dir, "topic", 0);
        defer log.deinit();

        var m1 = try Message.init(std.testing.allocator, null, "hello");
        defer m1.deinit(std.testing.allocator);
        _ = try log.append(&m1);
    }

    // Truncate the log to 8 bytes (only offset), making the timestamp read fail.
    const log_path = try std.fmt.allocPrint(std.testing.allocator, "{s}/{s}-{d}/{d:0>20}.log", .{ base_dir, "topic", @as(u32, 0), @as(u64, 0) });
    defer std.testing.allocator.free(log_path);

    var f = try std.fs.cwd().openFile(log_path, .{ .mode = .read_write });
    defer f.close();
    try f.setEndPos(8);

    try std.testing.expectError(error.CorruptedLog, Log.init(std.testing.allocator, base_dir, "topic", 0));
}
