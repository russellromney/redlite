//! Integration tests for Lua scripting (EVAL, EVALSHA, SCRIPT commands)
//!
//! Run with: cargo test --features lua --test lua_scripting -- --test-threads=1

#![cfg(feature = "lua")]

use redis::{Commands, RedisResult, Value};
use std::process::{Child, Command};
use std::thread;
use std::time::Duration;

// ============================================================================
// TEST HELPERS
// ============================================================================

struct TestServer {
    process: Child,
    port: u16,
}

impl TestServer {
    fn start(port: u16) -> Self {
        let child = Command::new("./target/release/redlite")
            .args(["--db=:memory:", &format!("--addr=127.0.0.1:{}", port)])
            .spawn()
            .or_else(|_| {
                Command::new("./target/debug/redlite")
                    .args(["--db=:memory:", &format!("--addr=127.0.0.1:{}", port)])
                    .spawn()
            })
            .expect("Failed to start server - run `cargo build --features lua` first");

        // Wait for server to be ready
        thread::sleep(Duration::from_millis(500));

        TestServer { process: child, port }
    }

    fn connection(&self) -> redis::Connection {
        let url = format!("redis://127.0.0.1:{}", self.port);
        redis::Client::open(url)
            .expect("Failed to create client")
            .get_connection()
            .expect("Failed to get connection")
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = self.process.kill();
    }
}

// ============================================================================
// BASIC EVAL TESTS
// ============================================================================

#[test]
fn test_eval_return_integer() {
    let server = TestServer::start(19001);
    let mut conn = server.connection();

    let result: i64 = redis::cmd("EVAL")
        .arg("return 42")
        .arg(0)
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, 42);
}

#[test]
fn test_eval_return_string() {
    let server = TestServer::start(19002);
    let mut conn = server.connection();

    let result: String = redis::cmd("EVAL")
        .arg("return 'hello'")
        .arg(0)
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, "hello");
}

#[test]
fn test_eval_return_array() {
    let server = TestServer::start(19003);
    let mut conn = server.connection();

    let result: Vec<i64> = redis::cmd("EVAL")
        .arg("return {1, 2, 3}")
        .arg(0)
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, vec![1, 2, 3]);
}

#[test]
fn test_eval_return_nil() {
    let server = TestServer::start(19004);
    let mut conn = server.connection();

    let result: Value = redis::cmd("EVAL")
        .arg("return nil")
        .arg(0)
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, Value::Nil);
}

// ============================================================================
// KEYS AND ARGV TESTS
// ============================================================================

#[test]
fn test_eval_keys_argv() {
    let server = TestServer::start(19005);
    let mut conn = server.connection();

    // Script that returns KEYS[1] and ARGV[1]
    let result: Vec<String> = redis::cmd("EVAL")
        .arg("return {KEYS[1], ARGV[1]}")
        .arg(1) // numkeys
        .arg("mykey")
        .arg("myvalue")
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, vec!["mykey", "myvalue"]);
}

#[test]
fn test_eval_multiple_keys_args() {
    let server = TestServer::start(19006);
    let mut conn = server.connection();

    let result: Vec<String> = redis::cmd("EVAL")
        .arg("return {KEYS[1], KEYS[2], ARGV[1], ARGV[2]}")
        .arg(2) // numkeys
        .arg("key1")
        .arg("key2")
        .arg("arg1")
        .arg("arg2")
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, vec!["key1", "key2", "arg1", "arg2"]);
}

// ============================================================================
// REDIS.CALL TESTS
// ============================================================================

#[test]
fn test_eval_redis_call_set_get() {
    let server = TestServer::start(19007);
    let mut conn = server.connection();

    // Set a value via Lua
    let _: String = redis::cmd("EVAL")
        .arg("return redis.call('SET', KEYS[1], ARGV[1])")
        .arg(1)
        .arg("lua_key")
        .arg("lua_value")
        .query(&mut conn)
        .unwrap();

    // Verify it was set
    let value: String = conn.get("lua_key").unwrap();
    assert_eq!(value, "lua_value");

    // Get it back via Lua
    let result: String = redis::cmd("EVAL")
        .arg("return redis.call('GET', KEYS[1])")
        .arg(1)
        .arg("lua_key")
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, "lua_value");
}

#[test]
fn test_eval_redis_call_incr() {
    let server = TestServer::start(19008);
    let mut conn = server.connection();

    let _: () = conn.set("counter", 10).unwrap();

    let result: i64 = redis::cmd("EVAL")
        .arg("return redis.call('INCR', KEYS[1])")
        .arg(1)
        .arg("counter")
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, 11);
}

#[test]
fn test_eval_redis_call_mget() {
    let server = TestServer::start(19009);
    let mut conn = server.connection();

    let _: () = conn.set("a", "1").unwrap();
    let _: () = conn.set("b", "2").unwrap();

    let result: Vec<String> = redis::cmd("EVAL")
        .arg("return redis.call('MGET', 'a', 'b')")
        .arg(0)
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, vec!["1", "2"]);
}

#[test]
fn test_eval_redis_call_hash_operations() {
    let server = TestServer::start(19010);
    let mut conn = server.connection();

    // Set hash fields via Lua
    let _: i64 = redis::cmd("EVAL")
        .arg(r#"
            redis.call('HSET', KEYS[1], 'field1', 'value1')
            redis.call('HSET', KEYS[1], 'field2', 'value2')
            return redis.call('HLEN', KEYS[1])
        "#)
        .arg(1)
        .arg("myhash")
        .query(&mut conn)
        .unwrap();

    // Verify via direct commands
    let field1: String = conn.hget("myhash", "field1").unwrap();
    assert_eq!(field1, "value1");
}

#[test]
fn test_eval_redis_call_list_operations() {
    let server = TestServer::start(19011);
    let mut conn = server.connection();

    let len: i64 = redis::cmd("EVAL")
        .arg(r#"
            redis.call('RPUSH', KEYS[1], 'a', 'b', 'c')
            return redis.call('LLEN', KEYS[1])
        "#)
        .arg(1)
        .arg("mylist")
        .query(&mut conn)
        .unwrap();

    assert_eq!(len, 3);

    let range: Vec<String> = redis::cmd("EVAL")
        .arg("return redis.call('LRANGE', KEYS[1], 0, -1)")
        .arg(1)
        .arg("mylist")
        .query(&mut conn)
        .unwrap();

    assert_eq!(range, vec!["a", "b", "c"]);
}

#[test]
fn test_eval_redis_call_set_operations() {
    let server = TestServer::start(19012);
    let mut conn = server.connection();

    let _: i64 = redis::cmd("EVAL")
        .arg("return redis.call('SADD', KEYS[1], 'a', 'b', 'c')")
        .arg(1)
        .arg("myset")
        .query(&mut conn)
        .unwrap();

    let is_member: i64 = redis::cmd("EVAL")
        .arg("return redis.call('SISMEMBER', KEYS[1], 'b')")
        .arg(1)
        .arg("myset")
        .query(&mut conn)
        .unwrap();

    assert_eq!(is_member, 1);
}

#[test]
fn test_eval_redis_call_sorted_set_operations() {
    let server = TestServer::start(19013);
    let mut conn = server.connection();

    let _: i64 = redis::cmd("EVAL")
        .arg(r#"
            redis.call('ZADD', KEYS[1], 1, 'a', 2, 'b', 3, 'c')
            return redis.call('ZCARD', KEYS[1])
        "#)
        .arg(1)
        .arg("myzset")
        .query(&mut conn)
        .unwrap();

    let members: Vec<String> = redis::cmd("EVAL")
        .arg("return redis.call('ZRANGE', KEYS[1], 0, -1)")
        .arg(1)
        .arg("myzset")
        .query(&mut conn)
        .unwrap();

    assert_eq!(members, vec!["a", "b", "c"]);
}

// ============================================================================
// REDIS.PCALL TESTS (protected call - errors returned as tables)
// ============================================================================

#[test]
fn test_eval_redis_pcall_error_handling() {
    let server = TestServer::start(19014);
    let mut conn = server.connection();

    // Set a string value
    let _: () = conn.set("string_key", "value").unwrap();

    // Try to use list operation on string - pcall returns error table
    let result: String = redis::cmd("EVAL")
        .arg(r#"
            local result = redis.pcall('LPUSH', KEYS[1], 'item')
            if result.err then
                return 'caught error'
            end
            return 'no error'
        "#)
        .arg(1)
        .arg("string_key")
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, "caught error");
}

// ============================================================================
// SCRIPT LOAD / EVALSHA TESTS
// ============================================================================

#[test]
fn test_script_load_and_evalsha() {
    let server = TestServer::start(19015);
    let mut conn = server.connection();

    // Load a script
    let sha1: String = redis::cmd("SCRIPT")
        .arg("LOAD")
        .arg("return ARGV[1]")
        .query(&mut conn)
        .unwrap();

    assert_eq!(sha1.len(), 40); // SHA1 hex is 40 chars

    // Execute via EVALSHA
    let result: String = redis::cmd("EVALSHA")
        .arg(&sha1)
        .arg(0)
        .arg("hello from evalsha")
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, "hello from evalsha");
}

#[test]
fn test_evalsha_not_found() {
    let server = TestServer::start(19016);
    let mut conn = server.connection();

    let result: RedisResult<String> = redis::cmd("EVALSHA")
        .arg("0000000000000000000000000000000000000000")
        .arg(0)
        .query(&mut conn);

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(err.to_string().contains("NOSCRIPT"));
}

#[test]
fn test_script_exists() {
    let server = TestServer::start(19017);
    let mut conn = server.connection();

    // Load a script
    let sha1: String = redis::cmd("SCRIPT")
        .arg("LOAD")
        .arg("return 1")
        .query(&mut conn)
        .unwrap();

    // Check EXISTS
    let exists: Vec<i64> = redis::cmd("SCRIPT")
        .arg("EXISTS")
        .arg(&sha1)
        .arg("0000000000000000000000000000000000000000")
        .query(&mut conn)
        .unwrap();

    assert_eq!(exists, vec![1, 0]);
}

#[test]
fn test_script_flush() {
    let server = TestServer::start(19018);
    let mut conn = server.connection();

    // Load a script
    let sha1: String = redis::cmd("SCRIPT")
        .arg("LOAD")
        .arg("return 1")
        .query(&mut conn)
        .unwrap();

    // Flush
    let _: String = redis::cmd("SCRIPT")
        .arg("FLUSH")
        .query(&mut conn)
        .unwrap();

    // Should no longer exist
    let exists: Vec<i64> = redis::cmd("SCRIPT")
        .arg("EXISTS")
        .arg(&sha1)
        .query(&mut conn)
        .unwrap();

    assert_eq!(exists, vec![0]);
}

// ============================================================================
// EVAL_RO / EVALSHA_RO TESTS (read-only mode)
// ============================================================================

#[test]
fn test_eval_ro_allows_reads() {
    let server = TestServer::start(19019);
    let mut conn = server.connection();

    // Set up some data
    let _: () = conn.set("key1", "value1").unwrap();

    // EVAL_RO should allow GET
    let result: String = redis::cmd("EVAL_RO")
        .arg("return redis.call('GET', KEYS[1])")
        .arg(1)
        .arg("key1")
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, "value1");
}

#[test]
fn test_eval_ro_blocks_writes() {
    let server = TestServer::start(19020);
    let mut conn = server.connection();

    // EVAL_RO should block SET
    let result: RedisResult<String> = redis::cmd("EVAL_RO")
        .arg("return redis.call('SET', KEYS[1], 'value')")
        .arg(1)
        .arg("key1")
        .query(&mut conn);

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(err.to_string().contains("Write commands are not allowed"));
}

#[test]
fn test_evalsha_ro_allows_reads() {
    let server = TestServer::start(19021);
    let mut conn = server.connection();

    // Set up data
    let _: () = conn.set("mykey", "myvalue").unwrap();

    // Load a read-only script
    let sha1: String = redis::cmd("SCRIPT")
        .arg("LOAD")
        .arg("return redis.call('GET', KEYS[1])")
        .query(&mut conn)
        .unwrap();

    // EVALSHA_RO should work
    let result: String = redis::cmd("EVALSHA_RO")
        .arg(&sha1)
        .arg(1)
        .arg("mykey")
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, "myvalue");
}

#[test]
fn test_evalsha_ro_blocks_writes() {
    let server = TestServer::start(19022);
    let mut conn = server.connection();

    // Load a script that writes
    let sha1: String = redis::cmd("SCRIPT")
        .arg("LOAD")
        .arg("return redis.call('SET', KEYS[1], ARGV[1])")
        .query(&mut conn)
        .unwrap();

    // EVALSHA_RO should block it
    let result: RedisResult<String> = redis::cmd("EVALSHA_RO")
        .arg(&sha1)
        .arg(1)
        .arg("key1")
        .arg("value1")
        .query(&mut conn);

    assert!(result.is_err());
}

// ============================================================================
// COMPLEX SCRIPT TESTS
// ============================================================================

#[test]
fn test_eval_complex_rate_limiter() {
    let server = TestServer::start(19023);
    let mut conn = server.connection();

    // Simple rate limiter script
    let script = r#"
        local key = KEYS[1]
        local limit = tonumber(ARGV[1])
        local current = redis.call('GET', key)

        if current and tonumber(current) >= limit then
            return 0  -- Rate limited
        end

        redis.call('INCR', key)
        return 1  -- Allowed
    "#;

    // First 3 calls should succeed (limit = 3)
    for _ in 0..3 {
        let result: i64 = redis::cmd("EVAL")
            .arg(script)
            .arg(1)
            .arg("rate:user1")
            .arg("3")
            .query(&mut conn)
            .unwrap();
        assert_eq!(result, 1);
    }

    // 4th call should be rate limited
    let result: i64 = redis::cmd("EVAL")
        .arg(script)
        .arg(1)
        .arg("rate:user1")
        .arg("3")
        .query(&mut conn)
        .unwrap();
    assert_eq!(result, 0);
}

#[test]
fn test_eval_atomic_transfer() {
    let server = TestServer::start(19024);
    let mut conn = server.connection();

    // Set up accounts
    let _: () = conn.set("account:a", "100").unwrap();
    let _: () = conn.set("account:b", "50").unwrap();

    // Atomic transfer script
    let script = r#"
        local from = KEYS[1]
        local to = KEYS[2]
        local amount = tonumber(ARGV[1])

        local balance = tonumber(redis.call('GET', from))
        if not balance or balance < amount then
            return -1  -- Insufficient funds
        end

        redis.call('DECRBY', from, amount)
        redis.call('INCRBY', to, amount)
        return 1  -- Success
    "#;

    // Transfer 30 from A to B
    let result: i64 = redis::cmd("EVAL")
        .arg(script)
        .arg(2)
        .arg("account:a")
        .arg("account:b")
        .arg("30")
        .query(&mut conn)
        .unwrap();
    assert_eq!(result, 1);

    // Verify balances
    let a: String = conn.get("account:a").unwrap();
    let b: String = conn.get("account:b").unwrap();
    assert_eq!(a, "70");
    assert_eq!(b, "80");

    // Try to transfer more than available
    let result: i64 = redis::cmd("EVAL")
        .arg(script)
        .arg(2)
        .arg("account:a")
        .arg("account:b")
        .arg("100")
        .query(&mut conn)
        .unwrap();
    assert_eq!(result, -1); // Insufficient funds
}

// ============================================================================
// SANDBOX TESTS
// ============================================================================

#[test]
fn test_eval_sandbox_no_os() {
    let server = TestServer::start(19025);
    let mut conn = server.connection();

    let result: RedisResult<i64> = redis::cmd("EVAL")
        .arg("return os.time()")
        .arg(0)
        .query(&mut conn);

    assert!(result.is_err());
}

#[test]
fn test_eval_sandbox_no_io() {
    let server = TestServer::start(19026);
    let mut conn = server.connection();

    let result: RedisResult<String> = redis::cmd("EVAL")
        .arg("return io.open('/etc/passwd')")
        .arg(0)
        .query(&mut conn);

    assert!(result.is_err());
}

#[test]
fn test_eval_sandbox_safe_functions_available() {
    let server = TestServer::start(19027);
    let mut conn = server.connection();

    // String functions
    let result: String = redis::cmd("EVAL")
        .arg("return string.upper('hello')")
        .arg(0)
        .query(&mut conn)
        .unwrap();
    assert_eq!(result, "HELLO");

    // Math functions
    let result: i64 = redis::cmd("EVAL")
        .arg("return math.floor(3.7)")
        .arg(0)
        .query(&mut conn)
        .unwrap();
    assert_eq!(result, 3);

    // Table functions
    let result: i64 = redis::cmd("EVAL")
        .arg("local t = {1,2,3}; return #t")
        .arg(0)
        .query(&mut conn)
        .unwrap();
    assert_eq!(result, 3);
}

// ============================================================================
// REGRESSION TESTS: Lua Fix #1 - Command coverage via dispatch_db_command_sync
// These test commands that were previously missing from the hand-rolled bridge
// ============================================================================

#[test]
fn test_lua_regression_json_set_get() {
    let server = TestServer::start(19101);
    let mut conn = server.connection();

    // JSON.SET via Lua (was missing from old bridge)
    let result: String = redis::cmd("EVAL")
        .arg(r#"return redis.call('JSON.SET', KEYS[1], '$', '{"name":"alice","age":30}')"#)
        .arg(1)
        .arg("user:1")
        .query(&mut conn)
        .unwrap();
    assert_eq!(result, "OK");

    // JSON.GET via Lua
    let result: String = redis::cmd("EVAL")
        .arg("return redis.call('JSON.GET', KEYS[1], '$.name')")
        .arg(1)
        .arg("user:1")
        .query(&mut conn)
        .unwrap();
    assert!(result.contains("alice"));
}

#[test]
fn test_lua_regression_json_type_del() {
    let server = TestServer::start(19102);
    let mut conn = server.connection();

    // Set up JSON doc
    let _: String = redis::cmd("JSON.SET")
        .arg("doc")
        .arg("$")
        .arg(r#"{"a":1,"b":"hello","c":[1,2]}"#)
        .query(&mut conn)
        .unwrap();

    // JSON.TYPE via Lua
    let result: String = redis::cmd("EVAL")
        .arg("return redis.call('JSON.TYPE', KEYS[1], '$.b')")
        .arg(1)
        .arg("doc")
        .query(&mut conn)
        .unwrap();
    assert!(result.contains("string"));

    // JSON.DEL via Lua (alias JSON.FORGET was also missing)
    let result: i64 = redis::cmd("EVAL")
        .arg("return redis.call('JSON.DEL', KEYS[1], '$.a')")
        .arg(1)
        .arg("doc")
        .query(&mut conn)
        .unwrap();
    assert_eq!(result, 1);
}

#[test]
fn test_lua_regression_bitmap_operations() {
    let server = TestServer::start(19103);
    let mut conn = server.connection();

    // SETBIT + GETBIT via Lua (bitmap commands were missing)
    let _: i64 = redis::cmd("EVAL")
        .arg(r#"
            redis.call('SETBIT', KEYS[1], 7, 1)
            redis.call('SETBIT', KEYS[1], 0, 1)
            return redis.call('GETBIT', KEYS[1], 7)
        "#)
        .arg(1)
        .arg("mybits")
        .query(&mut conn)
        .unwrap();

    // BITCOUNT via Lua
    let count: i64 = redis::cmd("EVAL")
        .arg("return redis.call('BITCOUNT', KEYS[1])")
        .arg(1)
        .arg("mybits")
        .query(&mut conn)
        .unwrap();
    assert_eq!(count, 2);
}

#[test]
fn test_lua_regression_scan_command() {
    let server = TestServer::start(19104);
    let mut conn = server.connection();

    // Set up some keys
    let _: () = conn.set("scan:a", "1").unwrap();
    let _: () = conn.set("scan:b", "2").unwrap();
    let _: () = conn.set("scan:c", "3").unwrap();

    // SCAN via Lua (was missing from old bridge)
    let result: Vec<Value> = redis::cmd("EVAL")
        .arg("return redis.call('SCAN', 0, 'MATCH', 'scan:*', 'COUNT', 100)")
        .arg(0)
        .query(&mut conn)
        .unwrap();

    // SCAN returns [cursor, [keys...]]
    assert_eq!(result.len(), 2);
}

#[test]
fn test_lua_regression_expire_ttl() {
    let server = TestServer::start(19105);
    let mut conn = server.connection();

    // EXPIRE + TTL via Lua
    let result: i64 = redis::cmd("EVAL")
        .arg(r#"
            redis.call('SET', KEYS[1], 'value')
            redis.call('EXPIRE', KEYS[1], 3600)
            return redis.call('TTL', KEYS[1])
        "#)
        .arg(1)
        .arg("ttl_key")
        .query(&mut conn)
        .unwrap();

    assert!(result > 0 && result <= 3600);
}

#[test]
fn test_lua_regression_type_command() {
    let server = TestServer::start(19106);
    let mut conn = server.connection();

    let _: () = conn.set("str_key", "value").unwrap();

    // TYPE command via Lua (was missing)
    let result: String = redis::cmd("EVAL")
        .arg("return redis.call('TYPE', KEYS[1])")
        .arg(1)
        .arg("str_key")
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, "string");
}

#[test]
fn test_lua_regression_multi_type_workflow() {
    let server = TestServer::start(19107);
    let mut conn = server.connection();

    // Complex multi-type workflow via Lua - exercises many dispatch paths
    let result: Vec<String> = redis::cmd("EVAL")
        .arg(r#"
            -- String ops
            redis.call('SET', 'k1', 'v1')
            redis.call('SET', 'k2', 'v2')

            -- Hash ops
            redis.call('HSET', 'h1', 'f1', 'val1', 'f2', 'val2')

            -- List ops
            redis.call('RPUSH', 'l1', 'a', 'b', 'c')

            -- Set ops
            redis.call('SADD', 's1', 'x', 'y', 'z')

            -- Sorted set ops
            redis.call('ZADD', 'z1', 1, 'low', 10, 'high')

            -- Read back via different commands
            local s = redis.call('GET', 'k1')
            local h = redis.call('HGET', 'h1', 'f1')
            local l = redis.call('LINDEX', 'l1', 0)
            local card = tostring(redis.call('SCARD', 's1'))
            local zr = redis.call('ZRANGE', 'z1', 0, 0)[1]

            return {s, h, l, card, zr}
        "#)
        .arg(0)
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, vec!["v1", "val1", "a", "3", "low"]);
}

// ============================================================================
// REGRESSION TESTS: Lua Fix #3 - Global state pollution between scripts
// ============================================================================

#[test]
fn test_lua_regression_global_pollution_prevented() {
    let server = TestServer::start(19108);
    let mut conn = server.connection();

    // Script 1: Set a global variable
    let _: i64 = redis::cmd("EVAL")
        .arg("my_secret_global = 42; return 1")
        .arg(0)
        .query(&mut conn)
        .unwrap();

    // Script 2: Try to read the global - should be nil (cleaned up)
    let result: Value = redis::cmd("EVAL")
        .arg("return my_secret_global")
        .arg(0)
        .query(&mut conn)
        .unwrap();

    assert_eq!(result, Value::Nil);
}

#[test]
fn test_lua_regression_global_function_pollution_prevented() {
    let server = TestServer::start(19109);
    let mut conn = server.connection();

    // Script 1: Define a global function
    let _: i64 = redis::cmd("EVAL")
        .arg("function my_helper() return 99 end; return my_helper()")
        .arg(0)
        .query(&mut conn)
        .unwrap();

    // Script 2: Try to call it - should fail (cleaned up)
    let result: RedisResult<i64> = redis::cmd("EVAL")
        .arg("return my_helper()")
        .arg(0)
        .query(&mut conn);

    assert!(result.is_err());
}

#[test]
fn test_lua_regression_builtins_survive_cleanup() {
    let server = TestServer::start(19110);
    let mut conn = server.connection();

    // Script 1: Set a global (triggers cleanup)
    let _: i64 = redis::cmd("EVAL")
        .arg("pollute = true; return 1")
        .arg(0)
        .query(&mut conn)
        .unwrap();

    // Script 2: Verify builtins still work
    let result: String = redis::cmd("EVAL")
        .arg("return string.upper('hello')")
        .arg(0)
        .query(&mut conn)
        .unwrap();
    assert_eq!(result, "HELLO");

    // Script 3: Verify redis.call still works
    let _: String = redis::cmd("EVAL")
        .arg("redis.call('SET', 'test', 'val'); return redis.call('GET', 'test')")
        .arg(0)
        .query(&mut conn)
        .unwrap();
}

// ============================================================================
// REGRESSION TESTS: Lua Fix #5 - Error prefix preservation
// ============================================================================

#[test]
fn test_lua_regression_wrongtype_error_preserved() {
    let server = TestServer::start(19111);
    let mut conn = server.connection();

    // Set a string key
    let _: () = conn.set("str", "hello").unwrap();

    // redis.pcall with wrong type - error should contain WRONGTYPE
    let result: String = redis::cmd("EVAL")
        .arg(r#"
            local ok, err = pcall(function()
                return redis.call('LPUSH', KEYS[1], 'item')
            end)
            if not ok then
                return tostring(err)
            end
            return 'no error'
        "#)
        .arg(1)
        .arg("str")
        .query(&mut conn)
        .unwrap();

    assert!(
        result.contains("WRONGTYPE"),
        "Error should contain WRONGTYPE prefix, got: {}",
        result
    );
}

#[test]
fn test_lua_regression_pcall_error_table_preserved() {
    let server = TestServer::start(19112);
    let mut conn = server.connection();

    // Set a string key
    let _: () = conn.set("str", "hello").unwrap();

    // redis.pcall returns error table with preserved prefix
    let result: String = redis::cmd("EVAL")
        .arg(r#"
            local result = redis.pcall('LPUSH', KEYS[1], 'item')
            if result.err then
                return result.err
            end
            return 'no error'
        "#)
        .arg(1)
        .arg("str")
        .query(&mut conn)
        .unwrap();

    assert!(
        result.contains("WRONGTYPE"),
        "pcall error table should preserve WRONGTYPE prefix, got: {}",
        result
    );
}

#[test]
fn test_lua_regression_unknown_command_error() {
    let server = TestServer::start(19113);
    let mut conn = server.connection();

    // Calling an unknown command should produce a clear error
    let result: RedisResult<String> = redis::cmd("EVAL")
        .arg("return redis.call('NOSUCHCOMMAND', 'arg1')")
        .arg(0)
        .query(&mut conn);

    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("unknown command") || err.contains("NOSUCHCOMMAND"),
        "Error should mention unknown command, got: {}",
        err
    );
}

// ============================================================================
// REGRESSION TESTS: Blocking commands rejected in Lua
// ============================================================================

#[test]
fn test_lua_regression_blocking_commands_rejected() {
    let server = TestServer::start(19114);
    let mut conn = server.connection();

    // BLPOP should be rejected inside Lua scripts
    let result: RedisResult<Value> = redis::cmd("EVAL")
        .arg("return redis.call('BLPOP', 'list', 0)")
        .arg(0)
        .query(&mut conn);

    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("not allowed from script"),
        "Blocking commands should be rejected, got: {}",
        err
    );
}
