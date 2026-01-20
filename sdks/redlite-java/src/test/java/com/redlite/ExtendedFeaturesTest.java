package com.redlite;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for extended features: HyperLogLog, Bloom Filter, and Time Series.
 */
@DisplayName("Extended Features")
class ExtendedFeaturesTest {
    private Redlite client;

    @BeforeEach
    void setUp() {
        client = new Redlite(":memory:");
    }

    @AfterEach
    void tearDown() {
        client.close();
    }

    // =========================================================================
    // HyperLogLog Tests
    // =========================================================================

    @Test
    @DisplayName("PFADD - add single element")
    void testPfaddSingleElement() {
        boolean modified = client.pfadd("hll", "a".getBytes(StandardCharsets.UTF_8));
        assertTrue(modified);
    }

    @Test
    @DisplayName("PFADD - duplicate returns false")
    void testPfaddDuplicate() {
        client.pfadd("hll", "a".getBytes(StandardCharsets.UTF_8));
        boolean modified = client.pfadd("hll", "a".getBytes(StandardCharsets.UTF_8));
        assertFalse(modified);
    }

    @Test
    @DisplayName("PFADD - multiple elements")
    void testPfaddMultipleElements() {
        boolean modified = client.pfadd("hll",
                "a".getBytes(StandardCharsets.UTF_8),
                "b".getBytes(StandardCharsets.UTF_8),
                "c".getBytes(StandardCharsets.UTF_8));
        assertTrue(modified);
    }

    @Test
    @DisplayName("PFCOUNT - single key")
    void testPfcountSingleKey() {
        client.pfadd("hll",
                "a".getBytes(StandardCharsets.UTF_8),
                "b".getBytes(StandardCharsets.UTF_8),
                "c".getBytes(StandardCharsets.UTF_8));
        long count = client.pfcount("hll");
        assertEquals(3L, count);
    }

    @Test
    @DisplayName("PFCOUNT - multiple keys union")
    void testPfcountMultipleKeys() {
        client.pfadd("hll1",
                "a".getBytes(StandardCharsets.UTF_8),
                "b".getBytes(StandardCharsets.UTF_8),
                "c".getBytes(StandardCharsets.UTF_8));
        client.pfadd("hll2",
                "c".getBytes(StandardCharsets.UTF_8),
                "d".getBytes(StandardCharsets.UTF_8),
                "e".getBytes(StandardCharsets.UTF_8));

        long count = client.pfcount("hll1", "hll2");
        assertEquals(5L, count);
    }

    @Test
    @DisplayName("PFMERGE - merge HyperLogLogs")
    void testPfmerge() {
        client.pfadd("src1",
                "a".getBytes(StandardCharsets.UTF_8),
                "b".getBytes(StandardCharsets.UTF_8),
                "c".getBytes(StandardCharsets.UTF_8));
        client.pfadd("src2",
                "c".getBytes(StandardCharsets.UTF_8),
                "d".getBytes(StandardCharsets.UTF_8),
                "e".getBytes(StandardCharsets.UTF_8));
        client.pfmerge("dest", "src1", "src2");

        long count = client.pfcount("dest");
        assertEquals(5L, count);
    }

    // =========================================================================
    // Bloom Filter Tests
    // =========================================================================

    @Test
    @DisplayName("BF.RESERVE - create filter")
    void testBfReserve() {
        client.bfReserve("bf", 0.01, 1000);
        long exists = client.exists("bf");
        assertEquals(1L, exists);
    }

    @Test
    @DisplayName("BF.ADD - add single item")
    void testBfAdd() {
        boolean added = client.bfAdd("bf", "hello".getBytes(StandardCharsets.UTF_8));
        assertTrue(added);
    }

    @Test
    @DisplayName("BF.ADD - duplicate returns false")
    void testBfAddDuplicate() {
        client.bfAdd("bf", "hello".getBytes(StandardCharsets.UTF_8));
        boolean added = client.bfAdd("bf", "hello".getBytes(StandardCharsets.UTF_8));
        assertFalse(added);
    }

    @Test
    @DisplayName("BF.EXISTS - finds existing item")
    void testBfExists() {
        client.bfAdd("bf", "hello".getBytes(StandardCharsets.UTF_8));
        boolean exists = client.bfExists("bf", "hello".getBytes(StandardCharsets.UTF_8));
        assertTrue(exists);
    }

    @Test
    @DisplayName("BF.EXISTS - returns false for missing item")
    void testBfExistsNegative() {
        client.bfAdd("bf", "hello".getBytes(StandardCharsets.UTF_8));
        boolean exists = client.bfExists("bf", "world".getBytes(StandardCharsets.UTF_8));
        assertFalse(exists);
    }

    @Test
    @DisplayName("BF.MADD - add multiple items")
    void testBfMadd() {
        boolean[] results = client.bfMadd("bf",
                "a".getBytes(StandardCharsets.UTF_8),
                "b".getBytes(StandardCharsets.UTF_8),
                "c".getBytes(StandardCharsets.UTF_8));
        assertArrayEquals(new boolean[]{true, true, true}, results);
    }

    @Test
    @DisplayName("BF.MADD - with duplicates")
    void testBfMaddWithDuplicates() {
        client.bfAdd("bf", "a".getBytes(StandardCharsets.UTF_8));
        client.bfAdd("bf", "b".getBytes(StandardCharsets.UTF_8));
        boolean[] results = client.bfMadd("bf",
                "a".getBytes(StandardCharsets.UTF_8),
                "c".getBytes(StandardCharsets.UTF_8),
                "b".getBytes(StandardCharsets.UTF_8));
        assertArrayEquals(new boolean[]{false, true, false}, results);
    }

    @Test
    @DisplayName("BF.MEXISTS - check multiple items")
    void testBfMexists() {
        client.bfMadd("bf",
                "a".getBytes(StandardCharsets.UTF_8),
                "b".getBytes(StandardCharsets.UTF_8),
                "c".getBytes(StandardCharsets.UTF_8));
        boolean[] results = client.bfMexists("bf",
                "a".getBytes(StandardCharsets.UTF_8),
                "b".getBytes(StandardCharsets.UTF_8),
                "c".getBytes(StandardCharsets.UTF_8),
                "x".getBytes(StandardCharsets.UTF_8));
        assertArrayEquals(new boolean[]{true, true, true, false}, results);
    }

    @Test
    @DisplayName("BF.CARD - cardinality estimate")
    void testBfCard() {
        client.bfAdd("bf", "a".getBytes(StandardCharsets.UTF_8));
        client.bfAdd("bf", "b".getBytes(StandardCharsets.UTF_8));
        client.bfAdd("bf", "c".getBytes(StandardCharsets.UTF_8));

        long count = client.bfCard("bf");
        assertEquals(3L, count);
    }

    @Test
    @DisplayName("BF.INFO - get metadata")
    void testBfInfo() {
        client.bfReserve("bf", 0.01, 1000);
        client.bfAdd("bf", "a".getBytes(StandardCharsets.UTF_8));
        client.bfAdd("bf", "b".getBytes(StandardCharsets.UTF_8));
        client.bfAdd("bf", "c".getBytes(StandardCharsets.UTF_8));

        BloomFilterInfo info = client.bfInfo("bf");
        assertTrue(info.capacity() > 0);
        assertTrue(info.size() > 0);
        assertTrue(info.numHashes() > 0);
        assertTrue(info.errorRate() > 0.0);
    }

    // =========================================================================
    // Time Series Tests
    // =========================================================================

    @Test
    @DisplayName("TS.ADD - with explicit timestamp")
    void testTsAddExplicitTimestamp() {
        long ts = client.tsAdd("ts", 1000, 25.5);
        assertEquals(1000L, ts);
    }

    @Test
    @DisplayName("TS.ADD - multiple points")
    void testTsAddMultiplePoints() {
        client.tsAdd("ts", 1000, 25.5);
        client.tsAdd("ts", 2000, 26.0);
        long ts = client.tsAdd("ts", 3000, 24.5);
        assertEquals(3000L, ts);
    }

    @Test
    @DisplayName("TS.ADD - auto timestamp")
    void testTsAddAutoTimestamp() {
        long ts = client.tsAdd("ts", 0, 25.5);
        assertTrue(ts > 0);
    }

    @Test
    @DisplayName("TS.GET - returns latest point")
    void testTsGet() {
        client.tsAdd("ts", 1000, 25.5);
        client.tsAdd("ts", 2000, 26.0);
        client.tsAdd("ts", 3000, 24.5);

        TSDataPoint point = client.tsGet("ts");
        assertNotNull(point);
        assertEquals(3000L, point.timestamp());
        assertEquals(24.5, point.value(), 0.001);
    }

    @Test
    @DisplayName("TS.GET - returns null for non-existent key")
    void testTsGetNonExistent() {
        TSDataPoint point = client.tsGet("nonexistent");
        assertNull(point);
    }

    @Test
    @DisplayName("TS.RANGE - full range")
    void testTsRangeFullRange() {
        client.tsAdd("ts", 1000, 25.5);
        client.tsAdd("ts", 2000, 26.0);
        client.tsAdd("ts", 3000, 24.5);

        var points = client.tsRange("ts", -1, -1);
        assertEquals(3, points.size());
    }

    @Test
    @DisplayName("TS.RANGE - partial range")
    void testTsRangePartialRange() {
        client.tsAdd("ts", 1000, 25.5);
        client.tsAdd("ts", 2000, 26.0);
        client.tsAdd("ts", 3000, 24.5);
        client.tsAdd("ts", 4000, 27.0);
        client.tsAdd("ts", 5000, 25.0);

        var points = client.tsRange("ts", 2000, 4000);
        assertEquals(3, points.size());
    }

    @Test
    @DisplayName("TS.RANGE - empty result")
    void testTsRangeEmpty() {
        client.tsAdd("ts", 1000, 25.5);
        var points = client.tsRange("ts", 5000, 6000);
        assertEquals(0, points.size());
    }

    @Test
    @DisplayName("TS.RANGE - with AVG aggregation")
    void testTsRangeAvgAggregation() {
        client.tsAdd("ts", 1000, 10.0);
        client.tsAdd("ts", 2000, 20.0);
        client.tsAdd("ts", 3000, 30.0);
        client.tsAdd("ts", 4000, 40.0);

        var points = client.tsRangeAgg("ts", -1, -1, "avg", 5000);
        assertFalse(points.isEmpty());
        assertEquals(25.0, points.get(0).value(), 0.01);
    }

    @Test
    @DisplayName("TS.RANGE - with SUM aggregation")
    void testTsRangeSumAggregation() {
        client.tsAdd("ts", 1000, 10.0);
        client.tsAdd("ts", 2000, 20.0);
        client.tsAdd("ts", 3000, 30.0);

        var points = client.tsRangeAgg("ts", -1, -1, "sum", 5000);
        assertFalse(points.isEmpty());
        assertEquals(60.0, points.get(0).value(), 0.01);
    }

    @Test
    @DisplayName("TS.RANGE - with MIN aggregation")
    void testTsRangeMinAggregation() {
        client.tsAdd("ts", 1000, 10.0);
        client.tsAdd("ts", 2000, 20.0);
        client.tsAdd("ts", 3000, 5.0);

        var points = client.tsRangeAgg("ts", -1, -1, "min", 5000);
        assertFalse(points.isEmpty());
        assertEquals(5.0, points.get(0).value(), 0.01);
    }

    @Test
    @DisplayName("TS.RANGE - with MAX aggregation")
    void testTsRangeMaxAggregation() {
        client.tsAdd("ts", 1000, 10.0);
        client.tsAdd("ts", 2000, 20.0);
        client.tsAdd("ts", 3000, 5.0);

        var points = client.tsRangeAgg("ts", -1, -1, "max", 5000);
        assertFalse(points.isEmpty());
        assertEquals(20.0, points.get(0).value(), 0.01);
    }

    @Test
    @DisplayName("TS.RANGE - with COUNT aggregation")
    void testTsRangeCountAggregation() {
        client.tsAdd("ts", 1000, 10.0);
        client.tsAdd("ts", 2000, 20.0);
        client.tsAdd("ts", 3000, 30.0);

        var points = client.tsRangeAgg("ts", -1, -1, "count", 5000);
        assertFalse(points.isEmpty());
        assertEquals(3.0, points.get(0).value(), 0.01);
    }

    @Test
    @DisplayName("TS.INFO - get metadata")
    void testTsInfo() {
        client.tsAdd("ts", 1000, 25.5);
        client.tsAdd("ts", 2000, 26.0);
        client.tsAdd("ts", 3000, 24.5);

        TSInfo info = client.tsInfo("ts");
        assertEquals(3L, info.totalSamples());
        assertEquals(1000L, info.firstTimestamp());
        assertEquals(3000L, info.lastTimestamp());
    }
}
