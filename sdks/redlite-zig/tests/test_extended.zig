/// Tests for extended features (HyperLogLog, Bloom Filter, TimeSeries)
const std = @import("std");
const redlite = @import("redlite");

test "PFADD adds elements" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    const elements1 = &[_][]const u8{"a"};
    try std.testing.expect(try db.pfadd("hll", elements1));
    try std.testing.expect(!try db.pfadd("hll", elements1)); // Already exists

    const elements2 = &[_][]const u8{ "b", "c" };
    try std.testing.expect(try db.pfadd("hll", elements2));
}

test "PFCOUNT returns cardinality" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    const elements1 = &[_][]const u8{ "a", "b", "c" };
    _ = try db.pfadd("hll1", elements1);
    const elements2 = &[_][]const u8{ "c", "d", "e" };
    _ = try db.pfadd("hll2", elements2);

    const keys1 = &[_][]const u8{"hll1"};
    try std.testing.expect(try db.pfcount(keys1) >= 3);

    const keys2 = &[_][]const u8{ "hll1", "hll2" };
    try std.testing.expect(try db.pfcount(keys2) >= 5);
}

test "PFMERGE merges HyperLogLogs" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    const elements1 = &[_][]const u8{ "a", "b", "c" };
    _ = try db.pfadd("hll1", elements1);
    const elements2 = &[_][]const u8{ "c", "d", "e" };
    _ = try db.pfadd("hll2", elements2);

    const sources = &[_][]const u8{ "hll1", "hll2" };
    try db.pfmerge("hll3", sources);

    const keys = &[_][]const u8{"hll3"};
    try std.testing.expect(try db.pfcount(keys) >= 5);
}

test "PFCOUNT handles empty HLL" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    const keys = &[_][]const u8{"nonexistent"};
    try std.testing.expectEqual(@as(i64, 0), try db.pfcount(keys));
}

test "BF.RESERVE creates filter" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    try db.bfReserve("bf", 0.01, 1000);
}

test "BF.ADD adds items" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    try db.bfReserve("bf", 0.01, 1000);
    try std.testing.expect(try db.bfAdd("bf", "item1"));
    try std.testing.expect(!try db.bfAdd("bf", "item1")); // Already added
}

test "BF.EXISTS checks items" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    try db.bfReserve("bf", 0.01, 1000);
    _ = try db.bfAdd("bf", "item1");
    try std.testing.expect(try db.bfExists("bf", "item1"));
    try std.testing.expect(!try db.bfExists("bf", "item2"));
}

test "BF.MADD adds multiple items" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    try db.bfReserve("bf", 0.01, 1000);
    const items1 = &[_][]const u8{ "item1", "item2", "item3" };
    const result1 = try db.bfMadd(std.testing.allocator, "bf", items1);
    defer std.testing.allocator.free(result1);

    try std.testing.expectEqual(@as(usize, 3), result1.len);
    try std.testing.expect(result1[0]);
    try std.testing.expect(result1[1]);
    try std.testing.expect(result1[2]);

    const items2 = &[_][]const u8{ "item1", "item4" };
    const result2 = try db.bfMadd(std.testing.allocator, "bf", items2);
    defer std.testing.allocator.free(result2);

    try std.testing.expectEqual(@as(usize, 2), result2.len);
    try std.testing.expect(!result2[0]); // Already exists
    try std.testing.expect(result2[1]); // New item
}

test "BF.MEXISTS checks multiple items" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    try db.bfReserve("bf", 0.01, 1000);
    const items_add = &[_][]const u8{ "item1", "item2" };
    const _ = try db.bfMadd(std.testing.allocator, "bf", items_add);
    std.testing.allocator.free(_);

    const items_check = &[_][]const u8{ "item1", "item2", "item3" };
    const result = try db.bfMexists(std.testing.allocator, "bf", items_check);
    defer std.testing.allocator.free(result);

    try std.testing.expectEqual(@as(usize, 3), result.len);
    try std.testing.expect(result[0]);
    try std.testing.expect(result[1]);
    try std.testing.expect(!result[2]);
}

test "BF.CARD returns cardinality" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    try db.bfReserve("bf", 0.01, 1000);
    const items = &[_][]const u8{ "item1", "item2", "item3" };
    const _ = try db.bfMadd(std.testing.allocator, "bf", items);
    std.testing.allocator.free(_);

    try std.testing.expectEqual(@as(i64, 3), try db.bfCard("bf"));
}

test "BF.INFO returns metadata" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    try db.bfReserve("bf", 0.01, 1000);
    const info = try db.bfInfo("bf");
    try std.testing.expectEqual(@as(i64, 1000), info.capacity);
    try std.testing.expectApproxEqRel(@as(f64, 0.01), info.error_rate, 0.001);
}

test "TS.ADD adds data points" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    const ts = try db.tsAdd("ts", 1000, 10.5);
    try std.testing.expect(ts > 0);
}

test "TS.ADD with auto timestamp" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    const ts = try db.tsAdd("ts", 0, 10.5);
    try std.testing.expect(ts > 0);
}

test "TS.GET retrieves latest point" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    _ = try db.tsAdd("ts", 1000, 10.5);
    _ = try db.tsAdd("ts", 2000, 20.5);
    const point = try db.tsGet("ts");
    try std.testing.expect(point != null);
    try std.testing.expectEqual(@as(i64, 2000), point.?.timestamp);
    try std.testing.expectApproxEqRel(@as(f64, 20.5), point.?.value, 0.001);
}

test "TS.GET returns null for nonexistent" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    const point = try db.tsGet("nonexistent");
    try std.testing.expect(point == null);
}

test "TS.RANGE retrieves range" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    _ = try db.tsAdd("ts", 1000, 10.0);
    _ = try db.tsAdd("ts", 2000, 20.0);
    _ = try db.tsAdd("ts", 3000, 30.0);

    const points = try db.tsRange(std.testing.allocator, "ts", 1000, 2000);
    defer std.testing.allocator.free(points);

    try std.testing.expectEqual(@as(usize, 2), points.len);
    try std.testing.expectEqual(@as(i64, 1000), points[0].timestamp);
    try std.testing.expectEqual(@as(i64, 2000), points[1].timestamp);
}

test "TS.RANGE with all data" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    _ = try db.tsAdd("ts", 1000, 10.0);
    _ = try db.tsAdd("ts", 2000, 20.0);

    const points = try db.tsRange(std.testing.allocator, "ts", -1, -1);
    defer std.testing.allocator.free(points);

    try std.testing.expectEqual(@as(usize, 2), points.len);
}

test "TS.RANGE returns empty for no matches" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    _ = try db.tsAdd("ts", 1000, 10.0);

    const points = try db.tsRange(std.testing.allocator, "ts", 5000, 6000);
    defer std.testing.allocator.free(points);

    try std.testing.expectEqual(@as(usize, 0), points.len);
}

test "TS.RANGE.AGG aggregates data" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    _ = try db.tsAdd("ts", 1000, 10.0);
    _ = try db.tsAdd("ts", 1500, 15.0);
    _ = try db.tsAdd("ts", 2000, 20.0);
    _ = try db.tsAdd("ts", 2500, 25.0);

    const points = try db.tsRangeAgg(std.testing.allocator, "ts", 1000, 3000, "avg", 1000);
    defer std.testing.allocator.free(points);

    try std.testing.expect(points.len > 0);
}

test "TS.RANGE.AGG supports different aggregations" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    _ = try db.tsAdd("ts", 1000, 10.0);
    _ = try db.tsAdd("ts", 2000, 20.0);
    _ = try db.tsAdd("ts", 3000, 30.0);

    const avg_pts = try db.tsRangeAgg(std.testing.allocator, "ts", 1000, 3000, "avg", 5000);
    defer std.testing.allocator.free(avg_pts);
    const sum_pts = try db.tsRangeAgg(std.testing.allocator, "ts", 1000, 3000, "sum", 5000);
    defer std.testing.allocator.free(sum_pts);
    const min_pts = try db.tsRangeAgg(std.testing.allocator, "ts", 1000, 3000, "min", 5000);
    defer std.testing.allocator.free(min_pts);
    const max_pts = try db.tsRangeAgg(std.testing.allocator, "ts", 1000, 3000, "max", 5000);
    defer std.testing.allocator.free(max_pts);
    const cnt_pts = try db.tsRangeAgg(std.testing.allocator, "ts", 1000, 3000, "count", 5000);
    defer std.testing.allocator.free(cnt_pts);

    try std.testing.expect(avg_pts.len > 0);
    try std.testing.expect(sum_pts.len > 0);
    try std.testing.expect(min_pts.len > 0);
    try std.testing.expect(max_pts.len > 0);
    try std.testing.expect(cnt_pts.len > 0);
}

test "TS.INFO returns metadata" {
    const db = try redlite.Database.openMemory();
    defer db.close();

    _ = try db.tsAdd("ts", 1000, 10.0);
    _ = try db.tsAdd("ts", 2000, 20.0);
    _ = try db.tsAdd("ts", 3000, 30.0);

    const info = try db.tsInfo("ts");
    try std.testing.expectEqual(@as(i64, 3), info.total_samples);
    try std.testing.expectEqual(@as(i64, 1000), info.first_timestamp);
    try std.testing.expectEqual(@as(i64, 3000), info.last_timestamp);
}
