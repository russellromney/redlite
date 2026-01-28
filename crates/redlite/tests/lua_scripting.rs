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
