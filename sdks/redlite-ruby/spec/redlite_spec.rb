# frozen_string_literal: true

require "spec_helper"

RSpec.describe Redlite do
  describe ".version" do
    it "returns a version string" do
      expect(Redlite::VERSION).to match(/\d+\.\d+\.\d+/)
    end
  end

  describe ".open" do
    it "opens an in-memory database" do
      db = Redlite.open
      expect(db).to be_a(Redlite::Database)
      expect(db.closed?).to be false
      db.close
      expect(db.closed?).to be true
    end

    it "supports block syntax" do
      result = Redlite.open do |db|
        db.set("key", "value")
        db.get("key")
      end
      expect(result).to eq("value")
    end
  end

  describe Redlite::Database do
    describe "string commands" do
      it "SET and GET roundtrip" do
        with_db do |db|
          expect(db.set("key", "value")).to be true
          expect(db.get("key")).to eq("value")
        end
      end

      it "returns nil for missing key" do
        with_db do |db|
          expect(db.get("nonexistent")).to be_nil
        end
      end

      it "SET with expiration" do
        with_db do |db|
          db.set("key", "value", ex: 100)
          expect(db.ttl("key")).to be > 0
        end
      end

      it "SETEX" do
        with_db do |db|
          db.setex("key", 100, "value")
          expect(db.get("key")).to eq("value")
          expect(db.ttl("key")).to be > 0
        end
      end

      it "GETDEL" do
        with_db do |db|
          db.set("key", "value")
          expect(db.getdel("key")).to eq("value")
          expect(db.get("key")).to be_nil
        end
      end

      it "APPEND" do
        with_db do |db|
          db.set("key", "Hello")
          length = db.append("key", " World")
          expect(length).to eq(11)
          expect(db.get("key")).to eq("Hello World")
        end
      end

      it "STRLEN" do
        with_db do |db|
          db.set("key", "Hello")
          expect(db.strlen("key")).to eq(5)
          expect(db.strlen("nonexistent")).to eq(0)
        end
      end

      it "GETRANGE" do
        with_db do |db|
          db.set("key", "Hello World")
          expect(db.getrange("key", 0, 4)).to eq("Hello")
          expect(db.getrange("key", -5, -1)).to eq("World")
        end
      end

      it "SETRANGE" do
        with_db do |db|
          db.set("key", "Hello World")
          db.setrange("key", 6, "Redis")
          expect(db.get("key")).to eq("Hello Redis")
        end
      end

      it "INCR/DECR" do
        with_db do |db|
          db.set("counter", "10")
          expect(db.incr("counter")).to eq(11)
          expect(db.decr("counter")).to eq(10)
          expect(db.incrby("counter", 5)).to eq(15)
          expect(db.decrby("counter", 3)).to eq(12)
        end
      end

      it "INCRBYFLOAT" do
        with_db do |db|
          db.set("float", "10.5")
          result = db.incrbyfloat("float", 0.1)
          expect(result).to be_within(0.001).of(10.6)
        end
      end

      it "MGET/MSET" do
        with_db do |db|
          db.mset("k1" => "v1", "k2" => "v2", "k3" => "v3")
          expect(db.mget("k1", "k2", "k3")).to eq(["v1", "v2", "v3"])
          expect(db.mget("k1", "nonexistent", "k3")).to eq(["v1", nil, "v3"])
        end
      end
    end

    describe "key commands" do
      it "DEL" do
        with_db do |db|
          db.set("k1", "v1")
          db.set("k2", "v2")
          expect(db.del("k1", "k2", "k3")).to eq(2)
          expect(db.get("k1")).to be_nil
        end
      end

      it "EXISTS" do
        with_db do |db|
          db.set("k1", "v1")
          db.set("k2", "v2")
          expect(db.exists("k1", "k2", "k3")).to eq(2)
        end
      end

      it "TYPE" do
        with_db do |db|
          db.set("string", "value")
          db.lpush("list", "item")
          db.sadd("set", "member")
          db.zadd("zset", { "member" => 1.0 })
          db.hset("hash", { "field" => "value" })

          expect(db.type("string")).to eq("string")
          expect(db.type("list")).to eq("list")
          expect(db.type("set")).to eq("set")
          expect(db.type("zset")).to eq("zset")
          expect(db.type("hash")).to eq("hash")
          expect(db.type("nonexistent")).to eq("none")
        end
      end

      it "TTL/PTTL" do
        with_db do |db|
          db.set("key", "value")
          expect(db.ttl("key")).to eq(-1)
          expect(db.ttl("nonexistent")).to eq(-2)

          db.expire("key", 100)
          expect(db.ttl("key")).to be > 0
          expect(db.pttl("key")).to be > 0
        end
      end

      it "EXPIRE/PEXPIRE" do
        with_db do |db|
          db.set("key", "value")
          expect(db.expire("key", 100)).to be true
          expect(db.expire("nonexistent", 100)).to be false
        end
      end

      it "PERSIST" do
        with_db do |db|
          db.setex("key", 100, "value")
          expect(db.persist("key")).to be true
          expect(db.ttl("key")).to eq(-1)
        end
      end

      it "RENAME" do
        with_db do |db|
          db.set("old", "value")
          db.rename("old", "new")
          expect(db.get("old")).to be_nil
          expect(db.get("new")).to eq("value")
        end
      end

      it "RENAMENX" do
        with_db do |db|
          db.set("old", "value")
          db.set("existing", "other")
          expect(db.renamenx("old", "new")).to be true
          expect(db.renamenx("new", "existing")).to be false
        end
      end

      it "KEYS" do
        with_db do |db|
          db.set("key1", "v1")
          db.set("key2", "v2")
          db.set("other", "v3")

          keys = db.keys("key*")
          expect(keys.sort).to eq(["key1", "key2"])
        end
      end

      it "DBSIZE" do
        with_db do |db|
          expect(db.dbsize).to eq(0)
          db.set("k1", "v1")
          db.set("k2", "v2")
          expect(db.dbsize).to eq(2)
        end
      end

      it "FLUSHDB" do
        with_db do |db|
          db.set("k1", "v1")
          db.set("k2", "v2")
          db.flushdb
          expect(db.dbsize).to eq(0)
        end
      end
    end

    describe "hash commands" do
      it "HSET/HGET" do
        with_db do |db|
          db.hset("hash", { "field" => "value" })
          expect(db.hget("hash", "field")).to eq("value")
          expect(db.hget("hash", "nonexistent")).to be_nil
        end
      end

      it "HDEL" do
        with_db do |db|
          db.hset("hash", { "f1" => "v1", "f2" => "v2" })
          expect(db.hdel("hash", "f1")).to eq(1)
          expect(db.hget("hash", "f1")).to be_nil
        end
      end

      it "HEXISTS" do
        with_db do |db|
          db.hset("hash", { "field" => "value" })
          expect(db.hexists("hash", "field")).to be true
          expect(db.hexists("hash", "nonexistent")).to be false
        end
      end

      it "HLEN" do
        with_db do |db|
          db.hset("hash", { "f1" => "v1", "f2" => "v2" })
          expect(db.hlen("hash")).to eq(2)
        end
      end

      it "HKEYS/HVALS" do
        with_db do |db|
          db.hset("hash", { "f1" => "v1", "f2" => "v2" })
          expect(db.hkeys("hash").sort).to eq(["f1", "f2"])
          expect(db.hvals("hash").sort).to eq(["v1", "v2"])
        end
      end

      it "HGETALL" do
        with_db do |db|
          db.hset("hash", { "f1" => "v1", "f2" => "v2" })
          expect(db.hgetall("hash")).to eq({ "f1" => "v1", "f2" => "v2" })
        end
      end

      it "HMGET" do
        with_db do |db|
          db.hset("hash", { "f1" => "v1", "f2" => "v2" })
          expect(db.hmget("hash", "f1", "f2", "f3")).to eq(["v1", "v2", nil])
        end
      end

      it "HINCRBY" do
        with_db do |db|
          db.hset("hash", { "counter" => "10" })
          expect(db.hincrby("hash", "counter", 5)).to eq(15)
        end
      end
    end

    describe "list commands" do
      it "LPUSH/RPUSH" do
        with_db do |db|
          expect(db.lpush("list", "a", "b")).to eq(2)
          expect(db.rpush("list", "c", "d")).to eq(4)
          expect(db.lrange("list", 0, -1)).to eq(["b", "a", "c", "d"])
        end
      end

      it "LPOP/RPOP" do
        with_db do |db|
          db.rpush("list", "a", "b", "c")
          expect(db.lpop("list")).to eq("a")
          expect(db.rpop("list")).to eq("c")
          expect(db.lrange("list", 0, -1)).to eq(["b"])
        end
      end

      it "LPOP/RPOP with count" do
        with_db do |db|
          db.rpush("list", "a", "b", "c", "d")
          expect(db.lpop("list", 2)).to eq(["a", "b"])
          expect(db.rpop("list", 2)).to eq(["d", "c"])
        end
      end

      it "LLEN" do
        with_db do |db|
          db.rpush("list", "a", "b", "c")
          expect(db.llen("list")).to eq(3)
        end
      end

      it "LRANGE" do
        with_db do |db|
          db.rpush("list", "a", "b", "c", "d", "e")
          expect(db.lrange("list", 0, 2)).to eq(["a", "b", "c"])
          expect(db.lrange("list", -2, -1)).to eq(["d", "e"])
        end
      end

      it "LINDEX" do
        with_db do |db|
          db.rpush("list", "a", "b", "c")
          expect(db.lindex("list", 0)).to eq("a")
          expect(db.lindex("list", -1)).to eq("c")
          expect(db.lindex("list", 100)).to be_nil
        end
      end
    end

    describe "set commands" do
      it "SADD/SMEMBERS" do
        with_db do |db|
          expect(db.sadd("set", "a", "b", "c")).to eq(3)
          expect(db.smembers("set").sort).to eq(["a", "b", "c"])
        end
      end

      it "SREM" do
        with_db do |db|
          db.sadd("set", "a", "b", "c")
          expect(db.srem("set", "a", "b")).to eq(2)
          expect(db.smembers("set")).to eq(["c"])
        end
      end

      it "SISMEMBER" do
        with_db do |db|
          db.sadd("set", "a", "b")
          expect(db.sismember("set", "a")).to be true
          expect(db.sismember("set", "z")).to be false
        end
      end

      it "SCARD" do
        with_db do |db|
          db.sadd("set", "a", "b", "c")
          expect(db.scard("set")).to eq(3)
        end
      end
    end

    describe "sorted set commands" do
      it "ZADD/ZRANGE" do
        with_db do |db|
          expect(db.zadd("zset", { "a" => 1.0, "b" => 2.0, "c" => 3.0 })).to eq(3)
          expect(db.zrange("zset", 0, -1)).to eq(["a", "b", "c"])
        end
      end

      it "ZRANGE with scores" do
        with_db do |db|
          db.zadd("zset", { "a" => 1.0, "b" => 2.0 })
          result = db.zrange("zset", 0, -1, with_scores: true)
          expect(result).to eq([["a", 1.0], ["b", 2.0]])
        end
      end

      it "ZREM" do
        with_db do |db|
          db.zadd("zset", { "a" => 1.0, "b" => 2.0, "c" => 3.0 })
          expect(db.zrem("zset", "a", "b")).to eq(2)
          expect(db.zrange("zset", 0, -1)).to eq(["c"])
        end
      end

      it "ZSCORE" do
        with_db do |db|
          db.zadd("zset", { "member" => 1.5 })
          expect(db.zscore("zset", "member")).to eq(1.5)
          expect(db.zscore("zset", "nonexistent")).to be_nil
        end
      end

      it "ZCARD" do
        with_db do |db|
          db.zadd("zset", { "a" => 1.0, "b" => 2.0 })
          expect(db.zcard("zset")).to eq(2)
        end
      end

      it "ZCOUNT" do
        with_db do |db|
          db.zadd("zset", { "a" => 1.0, "b" => 2.0, "c" => 3.0 })
          expect(db.zcount("zset", 1.0, 2.0)).to eq(2)
        end
      end

      it "ZINCRBY" do
        with_db do |db|
          db.zadd("zset", { "member" => 1.0 })
          expect(db.zincrby("zset", 2.5, "member")).to eq(3.5)
        end
      end

      it "ZREVRANGE" do
        with_db do |db|
          db.zadd("zset", { "a" => 1.0, "b" => 2.0, "c" => 3.0 })
          expect(db.zrevrange("zset", 0, -1)).to eq(["c", "b", "a"])
        end
      end
    end

    describe "error handling" do
      it "raises error when database is closed" do
        db = Redlite::Database.new
        db.close
        expect { db.get("key") }.to raise_error(Redlite::ConnectionClosedError)
      end
    end

    describe "HyperLogLog commands" do
      it "PFADD adds elements" do
        with_db do |db|
          expect(db.pfadd("hll", "a")).to be true
          expect(db.pfadd("hll", "a")).to be false # Already exists
          expect(db.pfadd("hll", "b", "c")).to be true
        end
      end

      it "PFCOUNT returns cardinality estimate" do
        with_db do |db|
          db.pfadd("hll1", "a", "b", "c")
          db.pfadd("hll2", "c", "d", "e")
          expect(db.pfcount("hll1")).to be >= 3
          expect(db.pfcount("hll1", "hll2")).to be >= 5
        end
      end

      it "PFMERGE merges HyperLogLogs" do
        with_db do |db|
          db.pfadd("hll1", "a", "b", "c")
          db.pfadd("hll2", "c", "d", "e")
          db.pfmerge("hll3", "hll1", "hll2")
          expect(db.pfcount("hll3")).to be >= 5
        end
      end

      it "PFADD handles empty elements" do
        with_db do |db|
          expect(db.pfadd("hll")).to be false
        end
      end

      it "PFCOUNT handles non-existent keys" do
        with_db do |db|
          expect(db.pfcount("nonexistent")).to eq(0)
        end
      end
    end

    describe "Bloom Filter commands" do
      it "BF.RESERVE creates a Bloom Filter" do
        with_db do |db|
          expect { db.bf_reserve("bf", 0.01, 1000) }.not_to raise_error
        end
      end

      it "BF.ADD adds items" do
        with_db do |db|
          db.bf_reserve("bf", 0.01, 1000)
          expect(db.bf_add("bf", "item1")).to be true
          expect(db.bf_add("bf", "item1")).to be false # Already added
        end
      end

      it "BF.EXISTS checks for items" do
        with_db do |db|
          db.bf_reserve("bf", 0.01, 1000)
          db.bf_add("bf", "item1")
          expect(db.bf_exists("bf", "item1")).to be true
          expect(db.bf_exists("bf", "item2")).to be false
        end
      end

      it "BF.MADD adds multiple items" do
        with_db do |db|
          db.bf_reserve("bf", 0.01, 1000)
          result = db.bf_madd("bf", "item1", "item2", "item3")
          expect(result).to eq([true, true, true])
          result = db.bf_madd("bf", "item1", "item4")
          expect(result).to eq([false, true])
        end
      end

      it "BF.MEXISTS checks multiple items" do
        with_db do |db|
          db.bf_reserve("bf", 0.01, 1000)
          db.bf_madd("bf", "item1", "item2")
          result = db.bf_mexists("bf", "item1", "item2", "item3")
          expect(result).to eq([true, true, false])
        end
      end

      it "BF.CARD returns cardinality" do
        with_db do |db|
          db.bf_reserve("bf", 0.01, 1000)
          db.bf_madd("bf", "item1", "item2", "item3")
          expect(db.bf_card("bf")).to eq(3)
        end
      end

      it "BF.INFO returns metadata" do
        with_db do |db|
          db.bf_reserve("bf", 0.01, 1000)
          info = db.bf_info("bf")
          expect(info).to be_a(Redlite::BloomFilterInfo)
          expect(info.capacity).to eq(1000)
          expect(info.error_rate).to be_within(0.001).of(0.01)
        end
      end

      it "handles empty item arrays" do
        with_db do |db|
          db.bf_reserve("bf", 0.01, 1000)
          expect(db.bf_madd("bf")).to eq([])
          expect(db.bf_mexists("bf")).to eq([])
        end
      end
    end

    describe "Time Series commands" do
      it "TS.ADD adds data points" do
        with_db do |db|
          timestamp = db.ts_add("ts", 1000, 10.5)
          expect(timestamp).to be > 0
        end
      end

      it "TS.ADD with auto timestamp" do
        with_db do |db|
          timestamp = db.ts_add("ts", 0, 10.5)
          expect(timestamp).to be > 0
        end
      end

      it "TS.GET retrieves latest data point" do
        with_db do |db|
          db.ts_add("ts", 1000, 10.5)
          db.ts_add("ts", 2000, 20.5)
          point = db.ts_get("ts")
          expect(point).to be_a(Redlite::TSDataPoint)
          expect(point.timestamp).to eq(2000)
          expect(point.value).to be_within(0.001).of(20.5)
        end
      end

      it "TS.GET returns nil for empty series" do
        with_db do |db|
          expect(db.ts_get("nonexistent")).to be_nil
        end
      end

      it "TS.RANGE retrieves data points in range" do
        with_db do |db|
          db.ts_add("ts", 1000, 10.0)
          db.ts_add("ts", 2000, 20.0)
          db.ts_add("ts", 3000, 30.0)
          points = db.ts_range("ts", 1000, 2000)
          expect(points.length).to eq(2)
          expect(points[0].timestamp).to eq(1000)
          expect(points[1].timestamp).to eq(2000)
        end
      end

      it "TS.RANGE with -1 for all data" do
        with_db do |db|
          db.ts_add("ts", 1000, 10.0)
          db.ts_add("ts", 2000, 20.0)
          points = db.ts_range("ts", -1, -1)
          expect(points.length).to eq(2)
        end
      end

      it "TS.RANGE returns empty array for no matches" do
        with_db do |db|
          db.ts_add("ts", 1000, 10.0)
          points = db.ts_range("ts", 5000, 6000)
          expect(points).to eq([])
        end
      end

      it "TS.RANGE_AGG aggregates data" do
        with_db do |db|
          db.ts_add("ts", 1000, 10.0)
          db.ts_add("ts", 1500, 15.0)
          db.ts_add("ts", 2000, 20.0)
          db.ts_add("ts", 2500, 25.0)
          points = db.ts_range_agg("ts", 1000, 3000, "avg", 1000)
          expect(points.length).to be > 0
          expect(points[0]).to be_a(Redlite::TSDataPoint)
        end
      end

      it "TS.RANGE_AGG supports different aggregations" do
        with_db do |db|
          db.ts_add("ts", 1000, 10.0)
          db.ts_add("ts", 2000, 20.0)
          db.ts_add("ts", 3000, 30.0)

          avg_points = db.ts_range_agg("ts", 1000, 3000, "avg", 5000)
          sum_points = db.ts_range_agg("ts", 1000, 3000, "sum", 5000)
          min_points = db.ts_range_agg("ts", 1000, 3000, "min", 5000)
          max_points = db.ts_range_agg("ts", 1000, 3000, "max", 5000)
          count_points = db.ts_range_agg("ts", 1000, 3000, "count", 5000)

          expect(avg_points.length).to be > 0
          expect(sum_points.length).to be > 0
          expect(min_points.length).to be > 0
          expect(max_points.length).to be > 0
          expect(count_points.length).to be > 0
        end
      end

      it "TS.INFO returns metadata" do
        with_db do |db|
          db.ts_add("ts", 1000, 10.0)
          db.ts_add("ts", 2000, 20.0)
          db.ts_add("ts", 3000, 30.0)
          info = db.ts_info("ts")
          expect(info).to be_a(Redlite::TSInfo)
          expect(info.total_samples).to eq(3)
          expect(info.first_timestamp).to eq(1000)
          expect(info.last_timestamp).to eq(3000)
        end
      end
    end

    describe "TSDataPoint" do
      it "converts to hash" do
        point = Redlite::TSDataPoint.new(1000, 10.5)
        expect(point.to_h).to eq({ timestamp: 1000, value: 10.5 })
      end

      it "converts to array" do
        point = Redlite::TSDataPoint.new(1000, 10.5)
        expect(point.to_a).to eq([1000, 10.5])
      end

      it "supports equality comparison" do
        point1 = Redlite::TSDataPoint.new(1000, 10.5)
        point2 = Redlite::TSDataPoint.new(1000, 10.5)
        point3 = Redlite::TSDataPoint.new(2000, 20.5)
        expect(point1).to eq(point2)
        expect(point1).not_to eq(point3)
      end
    end

    describe "TSInfo" do
      it "converts to hash" do
        info = Redlite::TSInfo.new(100, 1000, 5000)
        expect(info.to_h).to eq({
          total_samples: 100,
          first_timestamp: 1000,
          last_timestamp: 5000
        })
      end
    end

    describe "BloomFilterInfo" do
      it "converts to hash" do
        info = Redlite::BloomFilterInfo.new(1000, 500, 7, 0.01)
        expect(info.to_h).to eq({
          capacity: 1000,
          size: 500,
          num_hashes: 7,
          error_rate: 0.01
        })
      end

      it "supports equality comparison with tolerance" do
        info1 = Redlite::BloomFilterInfo.new(1000, 500, 7, 0.01)
        info2 = Redlite::BloomFilterInfo.new(1000, 500, 7, 0.0100001)
        info3 = Redlite::BloomFilterInfo.new(1000, 500, 7, 0.02)
        expect(info1).to eq(info2)
        expect(info1).not_to eq(info3)
      end
    end
  end
end
