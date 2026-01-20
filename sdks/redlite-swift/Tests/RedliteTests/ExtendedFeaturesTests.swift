import XCTest
@testable import Redlite

final class ExtendedFeaturesTests: XCTestCase {
    var db: Database!

    override func setUp() async throws {
        db = try Database.openMemory()
    }

    override func tearDown() async throws {
        db = nil
    }

    // MARK: - HyperLogLog Tests

    func testPfaddAddsElements() throws {
        XCTAssertTrue(try db.pfadd("hll", elements: [Data("a".utf8)]))
        XCTAssertFalse(try db.pfadd("hll", elements: [Data("a".utf8)])) // Already exists

        XCTAssertTrue(try db.pfadd("hll", elements: [Data("b".utf8), Data("c".utf8)]))
    }

    func testPfcountReturnsCardinality() throws {
        try db.pfadd("hll1", elements: [Data("a".utf8), Data("b".utf8), Data("c".utf8)])
        try db.pfadd("hll2", elements: [Data("c".utf8), Data("d".utf8), Data("e".utf8)])

        let count1 = try db.pfcount("hll1")
        XCTAssertGreaterThanOrEqual(count1, 3)

        let count2 = try db.pfcount("hll1", "hll2")
        XCTAssertGreaterThanOrEqual(count2, 5)
    }

    func testPfmergeMergesHyperLogLogs() throws {
        try db.pfadd("hll1", elements: [Data("a".utf8), Data("b".utf8), Data("c".utf8)])
        try db.pfadd("hll2", elements: [Data("c".utf8), Data("d".utf8), Data("e".utf8)])

        try db.pfmerge("hll3", sourcekeys: "hll1", "hll2")

        let count = try db.pfcount("hll3")
        XCTAssertGreaterThanOrEqual(count, 5)
    }

    func testPfcountHandlesEmptyHLL() throws {
        XCTAssertEqual(try db.pfcount("nonexistent"), 0)
    }

    // MARK: - Bloom Filter Tests

    func testBfReserveCreatesFilter() throws {
        try db.bfReserve("bf", errorRate: 0.01, capacity: 1000)
    }

    func testBfAddAddsItems() throws {
        try db.bfReserve("bf", errorRate: 0.01, capacity: 1000)

        XCTAssertTrue(try db.bfAdd("bf", item: Data("item1".utf8)))
        XCTAssertFalse(try db.bfAdd("bf", item: Data("item1".utf8))) // Already added
    }

    func testBfExistsChecksItems() throws {
        try db.bfReserve("bf", errorRate: 0.01, capacity: 1000)
        try db.bfAdd("bf", item: Data("item1".utf8))

        XCTAssertTrue(try db.bfExists("bf", item: Data("item1".utf8)))
        XCTAssertFalse(try db.bfExists("bf", item: Data("item2".utf8)))
    }

    func testBfMaddAddsMultipleItems() throws {
        try db.bfReserve("bf", errorRate: 0.01, capacity: 1000)

        let results1 = try db.bfMadd("bf", items: [
            Data("item1".utf8),
            Data("item2".utf8),
            Data("item3".utf8)
        ])
        XCTAssertEqual(results1.count, 3)
        XCTAssertTrue(results1[0])
        XCTAssertTrue(results1[1])
        XCTAssertTrue(results1[2])

        let results2 = try db.bfMadd("bf", items: [
            Data("item1".utf8),
            Data("item4".utf8)
        ])
        XCTAssertEqual(results2.count, 2)
        XCTAssertFalse(results2[0]) // Already exists
        XCTAssertTrue(results2[1]) // New item
    }

    func testBfMexistsChecksMultipleItems() throws {
        try db.bfReserve("bf", errorRate: 0.01, capacity: 1000)
        _ = try db.bfMadd("bf", items: [Data("item1".utf8), Data("item2".utf8)])

        let results = try db.bfMexists("bf", items: [
            Data("item1".utf8),
            Data("item2".utf8),
            Data("item3".utf8)
        ])
        XCTAssertEqual(results.count, 3)
        XCTAssertTrue(results[0])
        XCTAssertTrue(results[1])
        XCTAssertFalse(results[2])
    }

    func testBfCardReturnsCardinality() throws {
        try db.bfReserve("bf", errorRate: 0.01, capacity: 1000)
        _ = try db.bfMadd("bf", items: [
            Data("item1".utf8),
            Data("item2".utf8),
            Data("item3".utf8)
        ])

        XCTAssertEqual(try db.bfCard("bf"), 3)
    }

    func testBfInfoReturnsMetadata() throws {
        try db.bfReserve("bf", errorRate: 0.01, capacity: 1000)

        let info = try db.bfInfo("bf")
        XCTAssertEqual(info.capacity, 1000)
        XCTAssertEqual(info.errorRate, 0.01, accuracy: 0.001)
    }

    // MARK: - Time Series Tests

    func testTsAddAddsDataPoints() throws {
        let ts = try db.tsAdd("ts", timestamp: 1000, value: 10.5)
        XCTAssertGreaterThan(ts, 0)
    }

    func testTsAddWithAutoTimestamp() throws {
        let ts = try db.tsAdd("ts", timestamp: 0, value: 10.5)
        XCTAssertGreaterThan(ts, 0)
    }

    func testTsGetRetrievesLatestPoint() throws {
        try db.tsAdd("ts", timestamp: 1000, value: 10.5)
        try db.tsAdd("ts", timestamp: 2000, value: 20.5)

        let point = try db.tsGet("ts")
        XCTAssertNotNil(point)
        XCTAssertEqual(point?.timestamp, 2000)
        XCTAssertEqual(point?.value, 20.5)
    }

    func testTsGetReturnsNilForNonexistent() throws {
        XCTAssertNil(try db.tsGet("nonexistent"))
    }

    func testTsRangeRetrievesRange() throws {
        try db.tsAdd("ts", timestamp: 1000, value: 10.0)
        try db.tsAdd("ts", timestamp: 2000, value: 20.0)
        try db.tsAdd("ts", timestamp: 3000, value: 30.0)

        let points = try db.tsRange("ts", fromTimestamp: 1000, toTimestamp: 2000)
        XCTAssertEqual(points.count, 2)
        XCTAssertEqual(points[0].timestamp, 1000)
        XCTAssertEqual(points[1].timestamp, 2000)
    }

    func testTsRangeWithAllData() throws {
        try db.tsAdd("ts", timestamp: 1000, value: 10.0)
        try db.tsAdd("ts", timestamp: 2000, value: 20.0)

        let points = try db.tsRange("ts", fromTimestamp: -1, toTimestamp: -1)
        XCTAssertEqual(points.count, 2)
    }

    func testTsRangeReturnsEmptyForNoMatches() throws {
        try db.tsAdd("ts", timestamp: 1000, value: 10.0)

        let points = try db.tsRange("ts", fromTimestamp: 5000, toTimestamp: 6000)
        XCTAssertEqual(points.count, 0)
    }

    func testTsRangeAggAggregatesData() throws {
        try db.tsAdd("ts", timestamp: 1000, value: 10.0)
        try db.tsAdd("ts", timestamp: 1500, value: 15.0)
        try db.tsAdd("ts", timestamp: 2000, value: 20.0)
        try db.tsAdd("ts", timestamp: 2500, value: 25.0)

        let points = try db.tsRangeAgg("ts", fromTimestamp: 1000, toTimestamp: 3000, aggregation: "avg", bucketDuration: 1000)
        XCTAssertGreaterThan(points.count, 0)
    }

    func testTsRangeAggSupportsDifferentAggregations() throws {
        try db.tsAdd("ts", timestamp: 1000, value: 10.0)
        try db.tsAdd("ts", timestamp: 2000, value: 20.0)
        try db.tsAdd("ts", timestamp: 3000, value: 30.0)

        let avgPts = try db.tsRangeAgg("ts", fromTimestamp: 1000, toTimestamp: 3000, aggregation: "avg", bucketDuration: 5000)
        XCTAssertGreaterThan(avgPts.count, 0)

        let sumPts = try db.tsRangeAgg("ts", fromTimestamp: 1000, toTimestamp: 3000, aggregation: "sum", bucketDuration: 5000)
        XCTAssertGreaterThan(sumPts.count, 0)

        let minPts = try db.tsRangeAgg("ts", fromTimestamp: 1000, toTimestamp: 3000, aggregation: "min", bucketDuration: 5000)
        XCTAssertGreaterThan(minPts.count, 0)

        let maxPts = try db.tsRangeAgg("ts", fromTimestamp: 1000, toTimestamp: 3000, aggregation: "max", bucketDuration: 5000)
        XCTAssertGreaterThan(maxPts.count, 0)

        let cntPts = try db.tsRangeAgg("ts", fromTimestamp: 1000, toTimestamp: 3000, aggregation: "count", bucketDuration: 5000)
        XCTAssertGreaterThan(cntPts.count, 0)
    }

    func testTsInfoReturnsMetadata() throws {
        try db.tsAdd("ts", timestamp: 1000, value: 10.0)
        try db.tsAdd("ts", timestamp: 2000, value: 20.0)
        try db.tsAdd("ts", timestamp: 3000, value: 30.0)

        let info = try db.tsInfo("ts")
        XCTAssertEqual(info.totalSamples, 3)
        XCTAssertEqual(info.firstTimestamp, 1000)
        XCTAssertEqual(info.lastTimestamp, 3000)
    }
}
