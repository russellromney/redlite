package com.redlite

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.DisplayName

/**
 * Unit tests for extended features: HyperLogLog, Bloom Filter, and Time Series.
 */
@DisplayName("Extended Features")
class ExtendedFeaturesTest {
    private lateinit var client: Redlite

    @BeforeEach
    fun setUp() {
        client = Redlite.open(":memory:")
    }

    @AfterEach
    fun tearDown() {
        client.close()
    }

    // =========================================================================
    // HyperLogLog Tests
    // =========================================================================

    @Test
    @DisplayName("PFADD - add single element")
    fun testPfaddSingleElement() {
        val modified = client.pfadd("hll", "a".toByteArray())
        assertTrue(modified)
    }

    @Test
    @DisplayName("PFADD - duplicate returns false")
    fun testPfaddDuplicate() {
        client.pfadd("hll", "a".toByteArray())
        val modified = client.pfadd("hll", "a".toByteArray())
        assertFalse(modified)
    }

    @Test
    @DisplayName("PFADD - multiple elements")
    fun testPfaddMultipleElements() {
        val modified = client.pfadd("hll", "a".toByteArray(), "b".toByteArray(), "c".toByteArray())
        assertTrue(modified)
    }

    @Test
    @DisplayName("PFCOUNT - single key")
    fun testPfcountSingleKey() {
        client.pfadd("hll", "a".toByteArray(), "b".toByteArray(), "c".toByteArray())
        val count = client.pfcount("hll")
        assertEquals(3L, count)
    }

    @Test
    @DisplayName("PFCOUNT - multiple keys union")
    fun testPfcountMultipleKeys() {
        client.pfadd("hll1", "a".toByteArray(), "b".toByteArray(), "c".toByteArray())
        client.pfadd("hll2", "c".toByteArray(), "d".toByteArray(), "e".toByteArray())

        val count = client.pfcount("hll1", "hll2")
        assertEquals(5L, count)
    }

    @Test
    @DisplayName("PFMERGE - merge HyperLogLogs")
    fun testPfmerge() {
        client.pfadd("src1", "a".toByteArray(), "b".toByteArray(), "c".toByteArray())
        client.pfadd("src2", "c".toByteArray(), "d".toByteArray(), "e".toByteArray())
        client.pfmerge("dest", "src1", "src2")

        val count = client.pfcount("dest")
        assertEquals(5L, count)
    }

    // =========================================================================
    // Bloom Filter Tests
    // =========================================================================

    @Test
    @DisplayName("BF.RESERVE - create filter")
    fun testBfReserve() {
        client.bfReserve("bf", 0.01, 1000)
        val exists = client.exists("bf")
        assertEquals(1L, exists)
    }

    @Test
    @DisplayName("BF.ADD - add single item")
    fun testBfAdd() {
        val added = client.bfAdd("bf", "hello".toByteArray())
        assertTrue(added)
    }

    @Test
    @DisplayName("BF.ADD - duplicate returns false")
    fun testBfAddDuplicate() {
        client.bfAdd("bf", "hello".toByteArray())
        val added = client.bfAdd("bf", "hello".toByteArray())
        assertFalse(added)
    }

    @Test
    @DisplayName("BF.EXISTS - finds existing item")
    fun testBfExists() {
        client.bfAdd("bf", "hello".toByteArray())
        val exists = client.bfExists("bf", "hello".toByteArray())
        assertTrue(exists)
    }

    @Test
    @DisplayName("BF.EXISTS - returns false for missing item")
    fun testBfExistsNegative() {
        client.bfAdd("bf", "hello".toByteArray())
        val exists = client.bfExists("bf", "world".toByteArray())
        assertFalse(exists)
    }

    @Test
    @DisplayName("BF.MADD - add multiple items")
    fun testBfMadd() {
        val results = client.bfMadd("bf", "a".toByteArray(), "b".toByteArray(), "c".toByteArray())
        assertArrayEquals(booleanArrayOf(true, true, true), results)
    }

    @Test
    @DisplayName("BF.MADD - with duplicates")
    fun testBfMaddWithDuplicates() {
        client.bfAdd("bf", "a".toByteArray())
        client.bfAdd("bf", "b".toByteArray())
        val results = client.bfMadd("bf", "a".toByteArray(), "c".toByteArray(), "b".toByteArray())
        assertArrayEquals(booleanArrayOf(false, true, false), results)
    }

    @Test
    @DisplayName("BF.MEXISTS - check multiple items")
    fun testBfMexists() {
        client.bfMadd("bf", "a".toByteArray(), "b".toByteArray(), "c".toByteArray())
        val results = client.bfMexists("bf", "a".toByteArray(), "b".toByteArray(), "c".toByteArray(), "x".toByteArray())
        assertArrayEquals(booleanArrayOf(true, true, true, false), results)
    }

    @Test
    @DisplayName("BF.CARD - cardinality estimate")
    fun testBfCard() {
        client.bfAdd("bf", "a".toByteArray())
        client.bfAdd("bf", "b".toByteArray())
        client.bfAdd("bf", "c".toByteArray())

        val count = client.bfCard("bf")
        assertEquals(3L, count)
    }

    @Test
    @DisplayName("BF.INFO - get metadata")
    fun testBfInfo() {
        client.bfReserve("bf", 0.01, 1000)
        client.bfAdd("bf", "a".toByteArray())
        client.bfAdd("bf", "b".toByteArray())
        client.bfAdd("bf", "c".toByteArray())

        val info = client.bfInfo("bf")
        assertTrue(info.capacity > 0)
        assertTrue(info.numBits > 0)
        assertTrue(info.numHashes > 0)
        assertTrue(info.errorRate > 0.0)
    }

    // =========================================================================
    // Time Series Tests
    // =========================================================================

    @Test
    @DisplayName("TS.ADD - with explicit timestamp")
    fun testTsAddExplicitTimestamp() {
        val ts = client.tsAdd("ts", 1000, 25.5)
        assertEquals(1000L, ts)
    }

    @Test
    @DisplayName("TS.ADD - multiple points")
    fun testTsAddMultiplePoints() {
        client.tsAdd("ts", 1000, 25.5)
        client.tsAdd("ts", 2000, 26.0)
        val ts = client.tsAdd("ts", 3000, 24.5)
        assertEquals(3000L, ts)
    }

    @Test
    @DisplayName("TS.ADD - auto timestamp")
    fun testTsAddAutoTimestamp() {
        val ts = client.tsAdd("ts", 0, 25.5)
        assertTrue(ts > 0)
    }

    @Test
    @DisplayName("TS.GET - returns latest point")
    fun testTsGet() {
        client.tsAdd("ts", 1000, 25.5)
        client.tsAdd("ts", 2000, 26.0)
        client.tsAdd("ts", 3000, 24.5)

        val point = client.tsGet("ts")
        assertNotNull(point)
        assertEquals(3000L, point!!.timestamp)
        assertEquals(24.5, point.value, 0.001)
    }

    @Test
    @DisplayName("TS.GET - returns null for non-existent key")
    fun testTsGetNonExistent() {
        val point = client.tsGet("nonexistent")
        assertNull(point)
    }

    @Test
    @DisplayName("TS.RANGE - full range")
    fun testTsRangeFullRange() {
        client.tsAdd("ts", 1000, 25.5)
        client.tsAdd("ts", 2000, 26.0)
        client.tsAdd("ts", 3000, 24.5)

        val points = client.tsRange("ts", -1, -1)
        assertEquals(3, points.size)
    }

    @Test
    @DisplayName("TS.RANGE - partial range")
    fun testTsRangePartialRange() {
        client.tsAdd("ts", 1000, 25.5)
        client.tsAdd("ts", 2000, 26.0)
        client.tsAdd("ts", 3000, 24.5)
        client.tsAdd("ts", 4000, 27.0)
        client.tsAdd("ts", 5000, 25.0)

        val points = client.tsRange("ts", 2000, 4000)
        assertEquals(3, points.size)
    }

    @Test
    @DisplayName("TS.RANGE - empty result")
    fun testTsRangeEmpty() {
        client.tsAdd("ts", 1000, 25.5)
        val points = client.tsRange("ts", 5000, 6000)
        assertEquals(0, points.size)
    }

    @Test
    @DisplayName("TS.RANGE - with AVG aggregation")
    fun testTsRangeAvgAggregation() {
        client.tsAdd("ts", 1000, 10.0)
        client.tsAdd("ts", 2000, 20.0)
        client.tsAdd("ts", 3000, 30.0)
        client.tsAdd("ts", 4000, 40.0)

        val points = client.tsRangeAgg("ts", -1, -1, "avg", 5000)
        assertTrue(points.isNotEmpty())
        assertEquals(25.0, points[0].value, 0.01)
    }

    @Test
    @DisplayName("TS.RANGE - with SUM aggregation")
    fun testTsRangeSumAggregation() {
        client.tsAdd("ts", 1000, 10.0)
        client.tsAdd("ts", 2000, 20.0)
        client.tsAdd("ts", 3000, 30.0)

        val points = client.tsRangeAgg("ts", -1, -1, "sum", 5000)
        assertTrue(points.isNotEmpty())
        assertEquals(60.0, points[0].value, 0.01)
    }

    @Test
    @DisplayName("TS.RANGE - with MIN aggregation")
    fun testTsRangeMinAggregation() {
        client.tsAdd("ts", 1000, 10.0)
        client.tsAdd("ts", 2000, 20.0)
        client.tsAdd("ts", 3000, 5.0)

        val points = client.tsRangeAgg("ts", -1, -1, "min", 5000)
        assertTrue(points.isNotEmpty())
        assertEquals(5.0, points[0].value, 0.01)
    }

    @Test
    @DisplayName("TS.RANGE - with MAX aggregation")
    fun testTsRangeMaxAggregation() {
        client.tsAdd("ts", 1000, 10.0)
        client.tsAdd("ts", 2000, 20.0)
        client.tsAdd("ts", 3000, 5.0)

        val points = client.tsRangeAgg("ts", -1, -1, "max", 5000)
        assertTrue(points.isNotEmpty())
        assertEquals(20.0, points[0].value, 0.01)
    }

    @Test
    @DisplayName("TS.RANGE - with COUNT aggregation")
    fun testTsRangeCountAggregation() {
        client.tsAdd("ts", 1000, 10.0)
        client.tsAdd("ts", 2000, 20.0)
        client.tsAdd("ts", 3000, 30.0)

        val points = client.tsRangeAgg("ts", -1, -1, "count", 5000)
        assertTrue(points.isNotEmpty())
        assertEquals(3.0, points[0].value, 0.01)
    }

    @Test
    @DisplayName("TS.INFO - get metadata")
    fun testTsInfo() {
        client.tsAdd("ts", 1000, 25.5)
        client.tsAdd("ts", 2000, 26.0)
        client.tsAdd("ts", 3000, 24.5)

        val info = client.tsInfo("ts")
        assertEquals(3L, info.totalSamples)
        assertEquals(1000L, info.firstTimestamp)
        assertEquals(3000L, info.lastTimestamp)
    }
}
