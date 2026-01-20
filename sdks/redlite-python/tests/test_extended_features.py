"""Unit tests for extended features: HyperLogLog, Bloom Filter, and Time Series."""

import pytest
from redlite import Redlite


class TestHyperLogLog:
    """Tests for HyperLogLog commands."""

    @pytest.fixture
    def client(self):
        """Create an in-memory Redlite client."""
        db = Redlite(":memory:")
        yield db
        db.close()

    def test_pfadd_single_element(self, client):
        """PFADD - add single element."""
        modified = client.pfadd("hll", b"a")
        assert modified is True

    def test_pfadd_duplicate(self, client):
        """PFADD - duplicate returns false."""
        client.pfadd("hll", b"a")
        modified = client.pfadd("hll", b"a")
        assert modified is False

    def test_pfadd_multiple_elements(self, client):
        """PFADD - multiple elements."""
        modified = client.pfadd("hll", b"a", b"b", b"c")
        assert modified is True

    def test_pfcount_single_key(self, client):
        """PFCOUNT - single key."""
        client.pfadd("hll", b"a", b"b", b"c")
        count = client.pfcount("hll")
        assert count == 3

    def test_pfcount_multiple_keys(self, client):
        """PFCOUNT - multiple keys union."""
        client.pfadd("hll1", b"a", b"b", b"c")
        client.pfadd("hll2", b"c", b"d", b"e")
        count = client.pfcount("hll1", "hll2")
        assert count == 5

    def test_pfmerge(self, client):
        """PFMERGE - merge HyperLogLogs."""
        client.pfadd("src1", b"a", b"b", b"c")
        client.pfadd("src2", b"c", b"d", b"e")
        client.pfmerge("dest", "src1", "src2")
        count = client.pfcount("dest")
        assert count == 5


class TestBloomFilter:
    """Tests for Bloom Filter commands."""

    @pytest.fixture
    def client(self):
        """Create an in-memory Redlite client."""
        db = Redlite(":memory:")
        yield db
        db.close()

    def test_bf_reserve(self, client):
        """BF.RESERVE - create filter."""
        client.bf_reserve("bf", 0.01, 1000)
        exists = client.exists("bf")
        assert exists == 1

    def test_bf_add(self, client):
        """BF.ADD - add single item."""
        added = client.bf_add("bf", b"hello")
        assert added is True

    def test_bf_add_duplicate(self, client):
        """BF.ADD - duplicate returns false."""
        client.bf_add("bf", b"hello")
        added = client.bf_add("bf", b"hello")
        assert added is False

    def test_bf_exists(self, client):
        """BF.EXISTS - finds existing item."""
        client.bf_add("bf", b"hello")
        exists = client.bf_exists("bf", b"hello")
        assert exists is True

    def test_bf_exists_negative(self, client):
        """BF.EXISTS - returns false for missing item."""
        client.bf_add("bf", b"hello")
        exists = client.bf_exists("bf", b"world")
        assert exists is False

    def test_bf_madd(self, client):
        """BF.MADD - add multiple items."""
        results = client.bf_madd("bf", b"a", b"b", b"c")
        assert results == [True, True, True]

    def test_bf_madd_with_duplicates(self, client):
        """BF.MADD - with duplicates."""
        client.bf_add("bf", b"a")
        client.bf_add("bf", b"b")
        results = client.bf_madd("bf", b"a", b"c", b"b")
        assert results == [False, True, False]

    def test_bf_mexists(self, client):
        """BF.MEXISTS - check multiple items."""
        client.bf_madd("bf", b"a", b"b", b"c")
        results = client.bf_mexists("bf", b"a", b"b", b"c", b"x")
        assert results == [True, True, True, False]

    def test_bf_card(self, client):
        """BF.CARD - cardinality estimate."""
        client.bf_add("bf", b"a")
        client.bf_add("bf", b"b")
        client.bf_add("bf", b"c")
        count = client.bf_card("bf")
        assert count == 3

    def test_bf_info(self, client):
        """BF.INFO - get metadata."""
        client.bf_reserve("bf", 0.01, 1000)
        client.bf_add("bf", b"a")
        client.bf_add("bf", b"b")
        client.bf_add("bf", b"c")

        info = client.bf_info("bf")
        assert info["capacity"] > 0
        assert info["size"] > 0
        assert info["num_hashes"] > 0
        assert info["error_rate"] > 0.0


class TestTimeSeries:
    """Tests for Time Series commands."""

    @pytest.fixture
    def client(self):
        """Create an in-memory Redlite client."""
        db = Redlite(":memory:")
        yield db
        db.close()

    def test_ts_add_explicit_timestamp(self, client):
        """TS.ADD - with explicit timestamp."""
        ts = client.ts_add("ts", 1000, 25.5)
        assert ts == 1000

    def test_ts_add_multiple_points(self, client):
        """TS.ADD - multiple points."""
        client.ts_add("ts", 1000, 25.5)
        client.ts_add("ts", 2000, 26.0)
        ts = client.ts_add("ts", 3000, 24.5)
        assert ts == 3000

    def test_ts_add_auto_timestamp(self, client):
        """TS.ADD - auto timestamp."""
        ts = client.ts_add("ts", 0, 25.5)
        assert ts > 0

    def test_ts_get(self, client):
        """TS.GET - returns latest point."""
        client.ts_add("ts", 1000, 25.5)
        client.ts_add("ts", 2000, 26.0)
        client.ts_add("ts", 3000, 24.5)

        point = client.ts_get("ts")
        assert point is not None
        assert point[0] == 3000
        assert abs(point[1] - 24.5) < 0.001

    def test_ts_get_nonexistent(self, client):
        """TS.GET - returns None for non-existent key."""
        point = client.ts_get("nonexistent")
        assert point is None

    def test_ts_range_full_range(self, client):
        """TS.RANGE - full range."""
        client.ts_add("ts", 1000, 25.5)
        client.ts_add("ts", 2000, 26.0)
        client.ts_add("ts", 3000, 24.5)

        points = client.ts_range("ts", -1, -1)
        assert len(points) == 3

    def test_ts_range_partial_range(self, client):
        """TS.RANGE - partial range."""
        client.ts_add("ts", 1000, 25.5)
        client.ts_add("ts", 2000, 26.0)
        client.ts_add("ts", 3000, 24.5)
        client.ts_add("ts", 4000, 27.0)
        client.ts_add("ts", 5000, 25.0)

        points = client.ts_range("ts", 2000, 4000)
        assert len(points) == 3

    def test_ts_range_empty(self, client):
        """TS.RANGE - empty result."""
        client.ts_add("ts", 1000, 25.5)
        points = client.ts_range("ts", 5000, 6000)
        assert len(points) == 0

    def test_ts_range_avg_aggregation(self, client):
        """TS.RANGE - with AVG aggregation."""
        client.ts_add("ts", 1000, 10.0)
        client.ts_add("ts", 2000, 20.0)
        client.ts_add("ts", 3000, 30.0)
        client.ts_add("ts", 4000, 40.0)

        points = client.ts_range_agg("ts", -1, -1, "avg", 5000)
        assert len(points) > 0
        assert abs(points[0][1] - 25.0) < 0.01

    def test_ts_range_sum_aggregation(self, client):
        """TS.RANGE - with SUM aggregation."""
        client.ts_add("ts", 1000, 10.0)
        client.ts_add("ts", 2000, 20.0)
        client.ts_add("ts", 3000, 30.0)

        points = client.ts_range_agg("ts", -1, -1, "sum", 5000)
        assert len(points) > 0
        assert abs(points[0][1] - 60.0) < 0.01

    def test_ts_range_min_aggregation(self, client):
        """TS.RANGE - with MIN aggregation."""
        client.ts_add("ts", 1000, 10.0)
        client.ts_add("ts", 2000, 20.0)
        client.ts_add("ts", 3000, 5.0)

        points = client.ts_range_agg("ts", -1, -1, "min", 5000)
        assert len(points) > 0
        assert abs(points[0][1] - 5.0) < 0.01

    def test_ts_range_max_aggregation(self, client):
        """TS.RANGE - with MAX aggregation."""
        client.ts_add("ts", 1000, 10.0)
        client.ts_add("ts", 2000, 20.0)
        client.ts_add("ts", 3000, 5.0)

        points = client.ts_range_agg("ts", -1, -1, "max", 5000)
        assert len(points) > 0
        assert abs(points[0][1] - 20.0) < 0.01

    def test_ts_range_count_aggregation(self, client):
        """TS.RANGE - with COUNT aggregation."""
        client.ts_add("ts", 1000, 10.0)
        client.ts_add("ts", 2000, 20.0)
        client.ts_add("ts", 3000, 30.0)

        points = client.ts_range_agg("ts", -1, -1, "count", 5000)
        assert len(points) > 0
        assert abs(points[0][1] - 3.0) < 0.01

    def test_ts_info(self, client):
        """TS.INFO - get metadata."""
        client.ts_add("ts", 1000, 25.5)
        client.ts_add("ts", 2000, 26.0)
        client.ts_add("ts", 3000, 24.5)

        info = client.ts_info("ts")
        assert info["total_samples"] == 3
        assert info["first_timestamp"] == 1000
        assert info["last_timestamp"] == 3000
