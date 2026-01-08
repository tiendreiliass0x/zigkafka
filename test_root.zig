// Root test entrypoint.
//
// This keeps *tests themselves* in /tests while avoiding Zig's "import outside module path"
// restriction by making the module root the repository root.
//
// Run:
//   zig test test_root.zig
const std = @import("std");

pub const storage = struct {
    pub const Log = @import("src/storage/log.zig").Log;
};

pub const types = @import("src/common/types.zig");

comptime {
    _ = std;
    // Pull in all test files from /tests.
    _ = @import("tests/storage_log_test.zig");
}
