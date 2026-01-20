/**
 * Extended features test (HyperLogLog, Bloom Filter, TimeSeries)
 */

#include <iostream>
#include <string>
#include <vector>
#include <cassert>
#include <cmath>
#include <algorithm>
#include "../include/redlite/redlite.hpp"

using namespace redlite;

static int tests_passed = 0;
static int tests_failed = 0;

#define TEST(name) \
    std::cout << "  Testing: " << #name << "... "; \
    try {

#define END_TEST \
        std::cout << "OK\n"; \
        tests_passed++; \
    } catch (const std::exception& e) { \
        std::cout << "FAILED: " << e.what() << "\n"; \
        tests_failed++; \
    }

#define ASSERT(cond) if (!(cond)) throw std::runtime_error("Assertion failed: " #cond)
#define ASSERT_EQ(a, b) if ((a) != (b)) throw std::runtime_error("Assertion failed: " #a " == " #b)
#define ASSERT_GE(a, b) if ((a) < (b)) throw std::runtime_error("Assertion failed: " #a " >= " #b)
#define ASSERT_NEAR(a, b, tol) if (std::abs((a) - (b)) > (tol)) throw std::runtime_error("Assertion failed: " #a " ~= " #b)

void test_hyperloglog() {
    std::cout << "\n=== HyperLogLog Commands ===\n";

    TEST(PFADD_adds_elements) {
        auto db = Database::open_memory();
        ASSERT(db.pfadd("hll", {"a"}));
        ASSERT(!db.pfadd("hll", {"a"})); // Already exists
        ASSERT(db.pfadd("hll", {"b", "c"}));
    } END_TEST

    TEST(PFCOUNT_returns_cardinality) {
        auto db = Database::open_memory();
        db.pfadd("hll1", {"a", "b", "c"});
        db.pfadd("hll2", {"c", "d", "e"});
        ASSERT_GE(db.pfcount("hll1"), 3);
        ASSERT_GE(db.pfcount({"hll1", "hll2"}), 5);
    } END_TEST

    TEST(PFMERGE_merges_HLLs) {
        auto db = Database::open_memory();
        db.pfadd("hll1", {"a", "b", "c"});
        db.pfadd("hll2", {"c", "d", "e"});
        db.pfmerge("hll3", {"hll1", "hll2"});
        ASSERT_GE(db.pfcount("hll3"), 5);
    } END_TEST

    TEST(PFCOUNT_handles_empty) {
        auto db = Database::open_memory();
        ASSERT_EQ(db.pfcount("nonexistent"), 0);
    } END_TEST
}

void test_bloom_filter() {
    std::cout << "\n=== Bloom Filter Commands ===\n";

    TEST(BF_RESERVE_creates_filter) {
        auto db = Database::open_memory();
        db.bf_reserve("bf", 0.01, 1000);
        // Should not throw
    } END_TEST

    TEST(BF_ADD_adds_items) {
        auto db = Database::open_memory();
        db.bf_reserve("bf", 0.01, 1000);
        ASSERT(db.bf_add("bf", "item1"));
        ASSERT(!db.bf_add("bf", "item1")); // Already added
    } END_TEST

    TEST(BF_EXISTS_checks_items) {
        auto db = Database::open_memory();
        db.bf_reserve("bf", 0.01, 1000);
        db.bf_add("bf", "item1");
        ASSERT(db.bf_exists("bf", "item1"));
        ASSERT(!db.bf_exists("bf", "item2"));
    } END_TEST

    TEST(BF_MADD_adds_multiple) {
        auto db = Database::open_memory();
        db.bf_reserve("bf", 0.01, 1000);
        auto result = db.bf_madd("bf", {"item1", "item2", "item3"});
        ASSERT_EQ(result.size(), 3u);
        ASSERT(result[0]);
        ASSERT(result[1]);
        ASSERT(result[2]);

        auto result2 = db.bf_madd("bf", {"item1", "item4"});
        ASSERT_EQ(result2.size(), 2u);
        ASSERT(!result2[0]); // Already exists
        ASSERT(result2[1]);  // New item
    } END_TEST

    TEST(BF_MEXISTS_checks_multiple) {
        auto db = Database::open_memory();
        db.bf_reserve("bf", 0.01, 1000);
        db.bf_madd("bf", {"item1", "item2"});
        auto result = db.bf_mexists("bf", {"item1", "item2", "item3"});
        ASSERT_EQ(result.size(), 3u);
        ASSERT(result[0]);
        ASSERT(result[1]);
        ASSERT(!result[2]);
    } END_TEST

    TEST(BF_CARD_returns_cardinality) {
        auto db = Database::open_memory();
        db.bf_reserve("bf", 0.01, 1000);
        db.bf_madd("bf", {"item1", "item2", "item3"});
        ASSERT_EQ(db.bf_card("bf"), 3);
    } END_TEST

    TEST(BF_INFO_returns_metadata) {
        auto db = Database::open_memory();
        db.bf_reserve("bf", 0.01, 1000);
        auto info = db.bf_info("bf");
        ASSERT_EQ(info.capacity, 1000);
        ASSERT_NEAR(info.error_rate, 0.01, 0.001);
    } END_TEST
}

void test_timeseries() {
    std::cout << "\n=== Time Series Commands ===\n";

    TEST(TS_ADD_adds_data_points) {
        auto db = Database::open_memory();
        auto ts = db.ts_add("ts", 1000, 10.5);
        ASSERT(ts > 0);
    } END_TEST

    TEST(TS_ADD_with_auto_timestamp) {
        auto db = Database::open_memory();
        auto ts = db.ts_add("ts", 0, 10.5);
        ASSERT(ts > 0);
    } END_TEST

    TEST(TS_GET_retrieves_latest) {
        auto db = Database::open_memory();
        db.ts_add("ts", 1000, 10.5);
        db.ts_add("ts", 2000, 20.5);
        auto point = db.ts_get("ts");
        ASSERT(point.has_value());
        ASSERT_EQ(point->timestamp, 2000);
        ASSERT_NEAR(point->value, 20.5, 0.001);
    } END_TEST

    TEST(TS_GET_returns_empty_for_nonexistent) {
        auto db = Database::open_memory();
        auto point = db.ts_get("nonexistent");
        ASSERT(!point.has_value());
    } END_TEST

    TEST(TS_RANGE_retrieves_range) {
        auto db = Database::open_memory();
        db.ts_add("ts", 1000, 10.0);
        db.ts_add("ts", 2000, 20.0);
        db.ts_add("ts", 3000, 30.0);
        auto points = db.ts_range("ts", 1000, 2000);
        ASSERT_EQ(points.size(), 2u);
        ASSERT_EQ(points[0].timestamp, 1000);
        ASSERT_EQ(points[1].timestamp, 2000);
    } END_TEST

    TEST(TS_RANGE_with_all_data) {
        auto db = Database::open_memory();
        db.ts_add("ts", 1000, 10.0);
        db.ts_add("ts", 2000, 20.0);
        auto points = db.ts_range("ts", -1, -1);
        ASSERT_EQ(points.size(), 2u);
    } END_TEST

    TEST(TS_RANGE_returns_empty_for_no_matches) {
        auto db = Database::open_memory();
        db.ts_add("ts", 1000, 10.0);
        auto points = db.ts_range("ts", 5000, 6000);
        ASSERT_EQ(points.size(), 0u);
    } END_TEST

    TEST(TS_RANGE_AGG_aggregates_data) {
        auto db = Database::open_memory();
        db.ts_add("ts", 1000, 10.0);
        db.ts_add("ts", 1500, 15.0);
        db.ts_add("ts", 2000, 20.0);
        db.ts_add("ts", 2500, 25.0);
        auto points = db.ts_range_agg("ts", 1000, 3000, "avg", 1000);
        ASSERT(points.size() > 0);
    } END_TEST

    TEST(TS_RANGE_AGG_supports_different_aggregations) {
        auto db = Database::open_memory();
        db.ts_add("ts", 1000, 10.0);
        db.ts_add("ts", 2000, 20.0);
        db.ts_add("ts", 3000, 30.0);

        auto avg_pts = db.ts_range_agg("ts", 1000, 3000, "avg", 5000);
        auto sum_pts = db.ts_range_agg("ts", 1000, 3000, "sum", 5000);
        auto min_pts = db.ts_range_agg("ts", 1000, 3000, "min", 5000);
        auto max_pts = db.ts_range_agg("ts", 1000, 3000, "max", 5000);
        auto cnt_pts = db.ts_range_agg("ts", 1000, 3000, "count", 5000);

        ASSERT(avg_pts.size() > 0);
        ASSERT(sum_pts.size() > 0);
        ASSERT(min_pts.size() > 0);
        ASSERT(max_pts.size() > 0);
        ASSERT(cnt_pts.size() > 0);
    } END_TEST

    TEST(TS_INFO_returns_metadata) {
        auto db = Database::open_memory();
        db.ts_add("ts", 1000, 10.0);
        db.ts_add("ts", 2000, 20.0);
        db.ts_add("ts", 3000, 30.0);
        auto info = db.ts_info("ts");
        ASSERT_EQ(info.total_samples, 3);
        ASSERT_EQ(info.first_timestamp, 1000);
        ASSERT_EQ(info.last_timestamp, 3000);
    } END_TEST
}

int main() {
    std::cout << "Running Extended Features Tests...\n";

    test_hyperloglog();
    test_bloom_filter();
    test_timeseries();

    std::cout << "\n=== Test Summary ===\n";
    std::cout << "Passed: " << tests_passed << "\n";
    std::cout << "Failed: " << tests_failed << "\n";

    return tests_failed > 0 ? 1 : 0;
}
