using Xunit;

namespace Redlite.Tests;

public class ExtendedFeaturesTests : IDisposable
{
    private readonly RedliteDb _db;

    public ExtendedFeaturesTests()
    {
        _db = RedliteDb.OpenMemory();
    }

    public void Dispose()
    {
        _db.Dispose();
    }

    // ==================== HyperLogLog Tests ====================

    [Fact]
    public void Pfadd_AddsElements()
    {
        Assert.True(_db.Pfadd("hll", "a"u8.ToArray()));
        Assert.False(_db.Pfadd("hll", "a"u8.ToArray())); // Already exists

        Assert.True(_db.Pfadd("hll", "b"u8.ToArray(), "c"u8.ToArray()));
    }

    [Fact]
    public void Pfcount_ReturnsCardinality()
    {
        _db.Pfadd("hll1", "a"u8.ToArray(), "b"u8.ToArray(), "c"u8.ToArray());
        _db.Pfadd("hll2", "c"u8.ToArray(), "d"u8.ToArray(), "e"u8.ToArray());

        var count = _db.Pfcount("hll1");
        Assert.True(count >= 3);

        count = _db.Pfcount("hll1", "hll2");
        Assert.True(count >= 5);
    }

    [Fact]
    public void Pfmerge_MergesHyperLogLogs()
    {
        _db.Pfadd("hll1", "a"u8.ToArray(), "b"u8.ToArray(), "c"u8.ToArray());
        _db.Pfadd("hll2", "c"u8.ToArray(), "d"u8.ToArray(), "e"u8.ToArray());

        _db.Pfmerge("hll3", "hll1", "hll2");

        var count = _db.Pfcount("hll3");
        Assert.True(count >= 5);
    }

    [Fact]
    public void Pfcount_HandlesEmptyHLL()
    {
        Assert.Equal(0, _db.Pfcount("nonexistent"));
    }

    // ==================== Bloom Filter Tests ====================

    [Fact]
    public void BfReserve_CreatesFilter()
    {
        _db.BfReserve("bf", 0.01, 1000);
    }

    [Fact]
    public void BfAdd_AddsItems()
    {
        _db.BfReserve("bf", 0.01, 1000);

        Assert.True(_db.BfAdd("bf", "item1"u8.ToArray()));
        Assert.False(_db.BfAdd("bf", "item1"u8.ToArray())); // Already added
    }

    [Fact]
    public void BfExists_ChecksItems()
    {
        _db.BfReserve("bf", 0.01, 1000);
        _db.BfAdd("bf", "item1"u8.ToArray());

        Assert.True(_db.BfExists("bf", "item1"u8.ToArray()));
        Assert.False(_db.BfExists("bf", "item2"u8.ToArray()));
    }

    [Fact]
    public void BfMadd_AddsMultipleItems()
    {
        _db.BfReserve("bf", 0.01, 1000);

        var results = _db.BfMadd("bf", "item1"u8.ToArray(), "item2"u8.ToArray(), "item3"u8.ToArray());
        Assert.Equal(3, results.Length);
        Assert.True(results[0]);
        Assert.True(results[1]);
        Assert.True(results[2]);

        results = _db.BfMadd("bf", "item1"u8.ToArray(), "item4"u8.ToArray());
        Assert.Equal(2, results.Length);
        Assert.False(results[0]); // Already exists
        Assert.True(results[1]); // New item
    }

    [Fact]
    public void BfMexists_ChecksMultipleItems()
    {
        _db.BfReserve("bf", 0.01, 1000);
        _db.BfMadd("bf", "item1"u8.ToArray(), "item2"u8.ToArray());

        var results = _db.BfMexists("bf", "item1"u8.ToArray(), "item2"u8.ToArray(), "item3"u8.ToArray());
        Assert.Equal(3, results.Length);
        Assert.True(results[0]);
        Assert.True(results[1]);
        Assert.False(results[2]);
    }

    [Fact]
    public void BfCard_ReturnsCardinality()
    {
        _db.BfReserve("bf", 0.01, 1000);
        _db.BfMadd("bf", "item1"u8.ToArray(), "item2"u8.ToArray(), "item3"u8.ToArray());

        Assert.Equal(3, _db.BfCard("bf"));
    }

    [Fact]
    public void BfInfo_ReturnsMetadata()
    {
        _db.BfReserve("bf", 0.01, 1000);

        var info = _db.BfInfo("bf");
        Assert.Equal(1000, info.Capacity);
        Assert.InRange(info.ErrorRate, 0.009, 0.011);
    }

    // ==================== Time Series Tests ====================

    [Fact]
    public void TsAdd_AddsDataPoints()
    {
        var ts = _db.TsAdd("ts", 1000, 10.5);
        Assert.True(ts > 0);
    }

    [Fact]
    public void TsAdd_WithAutoTimestamp()
    {
        var ts = _db.TsAdd("ts", 0, 10.5);
        Assert.True(ts > 0);
    }

    [Fact]
    public void TsGet_RetrievesLatestPoint()
    {
        _db.TsAdd("ts", 1000, 10.5);
        _db.TsAdd("ts", 2000, 20.5);

        var point = _db.TsGet("ts");
        Assert.NotNull(point);
        Assert.Equal(2000, point.Value.Timestamp);
        Assert.Equal(20.5, point.Value.Value);
    }

    [Fact]
    public void TsGet_ReturnsNullForNonexistent()
    {
        Assert.Null(_db.TsGet("nonexistent"));
    }

    [Fact]
    public void TsRange_RetrievesRange()
    {
        _db.TsAdd("ts", 1000, 10.0);
        _db.TsAdd("ts", 2000, 20.0);
        _db.TsAdd("ts", 3000, 30.0);

        var points = _db.TsRange("ts", 1000, 2000);
        Assert.Equal(2, points.Length);
        Assert.Equal(1000, points[0].Timestamp);
        Assert.Equal(2000, points[1].Timestamp);
    }

    [Fact]
    public void TsRange_WithAllData()
    {
        _db.TsAdd("ts", 1000, 10.0);
        _db.TsAdd("ts", 2000, 20.0);

        var points = _db.TsRange("ts", -1, -1);
        Assert.Equal(2, points.Length);
    }

    [Fact]
    public void TsRange_ReturnsEmptyForNoMatches()
    {
        _db.TsAdd("ts", 1000, 10.0);

        var points = _db.TsRange("ts", 5000, 6000);
        Assert.Empty(points);
    }

    [Fact]
    public void TsRangeAgg_AggregatesData()
    {
        _db.TsAdd("ts", 1000, 10.0);
        _db.TsAdd("ts", 1500, 15.0);
        _db.TsAdd("ts", 2000, 20.0);
        _db.TsAdd("ts", 2500, 25.0);

        var points = _db.TsRangeAgg("ts", 1000, 3000, "avg", 1000);
        Assert.NotEmpty(points);
    }

    [Fact]
    public void TsRangeAgg_SupportsDifferentAggregations()
    {
        _db.TsAdd("ts", 1000, 10.0);
        _db.TsAdd("ts", 2000, 20.0);
        _db.TsAdd("ts", 3000, 30.0);

        var avgPts = _db.TsRangeAgg("ts", 1000, 3000, "avg", 5000);
        Assert.NotEmpty(avgPts);

        var sumPts = _db.TsRangeAgg("ts", 1000, 3000, "sum", 5000);
        Assert.NotEmpty(sumPts);

        var minPts = _db.TsRangeAgg("ts", 1000, 3000, "min", 5000);
        Assert.NotEmpty(minPts);

        var maxPts = _db.TsRangeAgg("ts", 1000, 3000, "max", 5000);
        Assert.NotEmpty(maxPts);

        var cntPts = _db.TsRangeAgg("ts", 1000, 3000, "count", 5000);
        Assert.NotEmpty(cntPts);
    }

    [Fact]
    public void TsInfo_ReturnsMetadata()
    {
        _db.TsAdd("ts", 1000, 10.0);
        _db.TsAdd("ts", 2000, 20.0);
        _db.TsAdd("ts", 3000, 30.0);

        var info = _db.TsInfo("ts");
        Assert.Equal(3, info.TotalSamples);
        Assert.Equal(1000, info.FirstTimestamp);
        Assert.Equal(3000, info.LastTimestamp);
    }
}
