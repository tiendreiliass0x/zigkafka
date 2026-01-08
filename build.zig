const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    // Main broker executable
    const broker_mod = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
    });
    const broker_exe = b.addExecutable(.{
        .name = "zigkafka-broker",
        .root_module = broker_mod,
    });
    b.installArtifact(broker_exe);

    // Producer example
    const producer_mod = b.createModule(.{
        .root_source_file = b.path("examples/producer_example.zig"),
        .target = target,
        .optimize = optimize,
    });
    const producer_example = b.addExecutable(.{
        .name = "producer-example",
        .root_module = producer_mod,
    });
    b.installArtifact(producer_example);

    // Consumer example
    const consumer_mod = b.createModule(.{
        .root_source_file = b.path("examples/consumer_example.zig"),
        .target = target,
        .optimize = optimize,
    });
    const consumer_example = b.addExecutable(.{
        .name = "consumer-example",
        .root_module = consumer_mod,
    });
    b.installArtifact(consumer_example);

    // Tests
    const main_tests = b.addTest(.{
        .root_module = broker_mod,
    });

    const run_main_tests = b.addRunArtifact(main_tests);
    const test_step = b.step("test", "Run library tests");
    test_step.dependOn(&run_main_tests.step);

    // Run commands
    const run_broker = b.addRunArtifact(broker_exe);
    if (b.args) |args| {
        run_broker.addArgs(args);
    }

    const run_step = b.step("run", "Run the broker");
    run_step.dependOn(&run_broker.step);
}
