use crate::db::*;
use std::sync::Arc;
// --- ZINTERSTORE and ZUNIONSTORE tests ---

#[test]
fn test_zinterstore_basic() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[
        ZMember::new(1.0, b"a".to_vec()),
        ZMember::new(2.0, b"b".to_vec()),
        ZMember::new(3.0, b"c".to_vec()),
    ]).unwrap();

    db.zadd("zset2", &[
        ZMember::new(10.0, b"b".to_vec()),
        ZMember::new(20.0, b"c".to_vec()),
        ZMember::new(30.0, b"d".to_vec()),
    ]).unwrap();

    // Intersection: b and c are in both
    let count = db.zinterstore("dest", &["zset1", "zset2"], None, None).unwrap();
    assert_eq!(count, 2);

    // Scores are summed by default
    assert_eq!(db.zscore("dest", b"b").unwrap(), Some(12.0)); // 2 + 10
    assert_eq!(db.zscore("dest", b"c").unwrap(), Some(23.0)); // 3 + 20
    assert!(db.zscore("dest", b"a").unwrap().is_none());
    assert!(db.zscore("dest", b"d").unwrap().is_none());
}

#[test]
fn test_zinterstore_with_weights() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[
        ZMember::new(1.0, b"a".to_vec()),
        ZMember::new(2.0, b"b".to_vec()),
    ]).unwrap();

    db.zadd("zset2", &[
        ZMember::new(10.0, b"a".to_vec()),
        ZMember::new(20.0, b"b".to_vec()),
    ]).unwrap();

    let count = db.zinterstore("dest", &["zset1", "zset2"], Some(&[2.0, 3.0]), None).unwrap();
    assert_eq!(count, 2);

    // Weighted scores: a = 1*2 + 10*3 = 32, b = 2*2 + 20*3 = 64
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(32.0));
    assert_eq!(db.zscore("dest", b"b").unwrap(), Some(64.0));
}

#[test]
fn test_zinterstore_aggregate_min() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(5.0, b"a".to_vec())]).unwrap();
    db.zadd("zset2", &[ZMember::new(10.0, b"a".to_vec())]).unwrap();

    let count = db.zinterstore("dest", &["zset1", "zset2"], None, Some("MIN")).unwrap();
    assert_eq!(count, 1);
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(5.0));
}

#[test]
fn test_zinterstore_aggregate_max() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(5.0, b"a".to_vec())]).unwrap();
    db.zadd("zset2", &[ZMember::new(10.0, b"a".to_vec())]).unwrap();

    let count = db.zinterstore("dest", &["zset1", "zset2"], None, Some("MAX")).unwrap();
    assert_eq!(count, 1);
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(10.0));
}

#[test]
fn test_zinterstore_empty_result() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(1.0, b"a".to_vec())]).unwrap();
    db.zadd("zset2", &[ZMember::new(1.0, b"b".to_vec())]).unwrap();

    // No common members
    let count = db.zinterstore("dest", &["zset1", "zset2"], None, None).unwrap();
    assert_eq!(count, 0);
}

#[test]
fn test_zunionstore_basic() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[
        ZMember::new(1.0, b"a".to_vec()),
        ZMember::new(2.0, b"b".to_vec()),
    ]).unwrap();

    db.zadd("zset2", &[
        ZMember::new(10.0, b"b".to_vec()),
        ZMember::new(20.0, b"c".to_vec()),
    ]).unwrap();

    // Union: a, b, c
    let count = db.zunionstore("dest", &["zset1", "zset2"], None, None).unwrap();
    assert_eq!(count, 3);

    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(1.0));
    assert_eq!(db.zscore("dest", b"b").unwrap(), Some(12.0)); // 2 + 10
    assert_eq!(db.zscore("dest", b"c").unwrap(), Some(20.0));
}

#[test]
fn test_zunionstore_with_weights() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(1.0, b"a".to_vec())]).unwrap();
    db.zadd("zset2", &[ZMember::new(2.0, b"a".to_vec())]).unwrap();

    let count = db.zunionstore("dest", &["zset1", "zset2"], Some(&[2.0, 3.0]), None).unwrap();
    assert_eq!(count, 1);

    // Weighted: 1*2 + 2*3 = 8
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(8.0));
}

#[test]
fn test_zunionstore_aggregate_min() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(5.0, b"a".to_vec())]).unwrap();
    db.zadd("zset2", &[ZMember::new(10.0, b"a".to_vec())]).unwrap();

    let count = db.zunionstore("dest", &["zset1", "zset2"], None, Some("MIN")).unwrap();
    assert_eq!(count, 1);
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(5.0));
}

#[test]
fn test_zunionstore_aggregate_max() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(5.0, b"a".to_vec())]).unwrap();
    db.zadd("zset2", &[ZMember::new(10.0, b"a".to_vec())]).unwrap();

    let count = db.zunionstore("dest", &["zset1", "zset2"], None, Some("MAX")).unwrap();
    assert_eq!(count, 1);
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(10.0));
}

#[test]
fn test_zunionstore_nonexistent_keys() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(1.0, b"a".to_vec())]).unwrap();

    // Union with nonexistent key
    let count = db.zunionstore("dest", &["zset1", "nokey"], None, None).unwrap();
    assert_eq!(count, 1);
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(1.0));
}

// ============================================
// BLPOP / BRPOP Tests (Session 35)
// ============================================

#[tokio::test]
async fn test_blpop_immediate_data() {
    // Data already in list - returns immediately without blocking
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"first", b"second"]).unwrap();

    let result = db.blpop(&["mylist"], 1.0).await.unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "mylist");
    assert_eq!(value, b"first".to_vec());

    // Second pop should get second value
    let result2 = db.blpop(&["mylist"], 1.0).await.unwrap();
    assert!(result2.is_some());
    let (key2, value2) = result2.unwrap();
    assert_eq!(key2, "mylist");
    assert_eq!(value2, b"second".to_vec());
}

#[tokio::test]
async fn test_blpop_timeout_empty() {
    // Empty list - should timeout and return None
    let db = Db::open_memory().unwrap();

    let start = std::time::Instant::now();
    let result = db.blpop(&["emptylist"], 0.2).await.unwrap();
    let elapsed = start.elapsed();

    assert!(result.is_none());
    // Should have waited at least ~200ms
    assert!(elapsed.as_millis() >= 180, "Should wait for timeout");
}

#[tokio::test]
async fn test_blpop_multiple_keys() {
    // Multiple keys - first non-empty key wins
    let db = Db::open_memory().unwrap();

    // Only second key has data
    db.rpush("list2", &[b"value2"]).unwrap();

    let result = db.blpop(&["list1", "list2", "list3"], 1.0).await.unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "list2");
    assert_eq!(value, b"value2".to_vec());
}

#[tokio::test]
async fn test_blpop_key_priority() {
    // Keys are checked in order - first key with data wins even if later keys also have data
    let db = Db::open_memory().unwrap();

    db.rpush("high", &[b"high_value"]).unwrap();
    db.rpush("low", &[b"low_value"]).unwrap();

    // Should pop from "high" because it's first in list
    let result = db.blpop(&["high", "low"], 1.0).await.unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "high");
    assert_eq!(value, b"high_value".to_vec());

    // Next pop should get from "low"
    let result2 = db.blpop(&["high", "low"], 1.0).await.unwrap();
    assert!(result2.is_some());
    let (key2, value2) = result2.unwrap();
    assert_eq!(key2, "low");
    assert_eq!(value2, b"low_value".to_vec());
}

#[tokio::test]
async fn test_blpop_timeout_zero() {
    // timeout=0 means wait forever - test with concurrent push
    let db = Arc::new(Db::open_memory().unwrap());
    let notifier = Arc::new(std::sync::RwLock::new(std::collections::HashMap::new()));
    db.with_notifier(notifier);

    let db_clone = db.clone();

    // Spawn a task that will push after a short delay
    let push_handle = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        db_clone.rpush("waitlist", &[b"pushed_value"]).unwrap();
        db_clone.notify_key("waitlist").await.ok();
    });

    // BLPOP with timeout=0 should wait indefinitely until data arrives
    // We wrap with manual timeout to avoid hanging if test fails
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        db.blpop(&["waitlist"], 0.0)  // Actually use timeout=0 now that overflow is fixed
    ).await;

    push_handle.await.unwrap();

    assert!(result.is_ok(), "Should not timeout");
    let blpop_result = result.unwrap().unwrap();
    assert!(blpop_result.is_some());
    let (key, value) = blpop_result.unwrap();
    assert_eq!(key, "waitlist");
    assert_eq!(value, b"pushed_value".to_vec());
}

#[tokio::test]
async fn test_blpop_binary_data() {
    // Binary data with null bytes and high bytes should work
    let db = Db::open_memory().unwrap();

    let binary_data: &[u8] = &[0x00, 0x01, 0xFF, 0xFE, 0x00, 0x80, 0x7F];
    db.rpush("binlist", &[binary_data]).unwrap();

    let result = db.blpop(&["binlist"], 1.0).await.unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "binlist");
    assert_eq!(value, binary_data.to_vec());
}

#[tokio::test]
async fn test_brpop_immediate_data() {
    // BRPOP pops from right - data already in list returns immediately
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"first", b"second"]).unwrap();

    let result = db.brpop(&["mylist"], 1.0).await.unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "mylist");
    assert_eq!(value, b"second".to_vec()); // BRPOP gets from right

    // Second pop should get first value (which is now at the right)
    let result2 = db.brpop(&["mylist"], 1.0).await.unwrap();
    assert!(result2.is_some());
    let (key2, value2) = result2.unwrap();
    assert_eq!(key2, "mylist");
    assert_eq!(value2, b"first".to_vec());
}

#[tokio::test]
async fn test_brpop_timeout_empty() {
    // Empty list - should timeout and return None
    let db = Db::open_memory().unwrap();

    let start = std::time::Instant::now();
    let result = db.brpop(&["emptylist"], 0.2).await.unwrap();
    let elapsed = start.elapsed();

    assert!(result.is_none());
    // Should have waited at least ~200ms
    assert!(elapsed.as_millis() >= 180, "Should wait for timeout");
}

#[tokio::test]
async fn test_blpop_concurrent_push() {
    // Test that BLPOP wakes up when another task pushes
    let db = Arc::new(Db::open_memory().unwrap());
    let notifier = Arc::new(std::sync::RwLock::new(std::collections::HashMap::new()));
    db.with_notifier(notifier);

    let db_clone = db.clone();

    // Spawn a task that will push after a delay
    let push_handle = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        db_clone.rpush("concurrent", &[b"async_value"]).unwrap();
        // Notify the key so BLPOP wakes up
        db_clone.notify_key("concurrent").await.ok();
    });

    let start = std::time::Instant::now();
    let result = db.blpop(&["concurrent"], 2.0).await.unwrap();
    let elapsed = start.elapsed();

    push_handle.await.unwrap();

    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "concurrent");
    assert_eq!(value, b"async_value".to_vec());
    // Should have returned quickly after the push (well before 2s timeout)
    assert!(elapsed.as_millis() < 1000, "Should return soon after push, not wait full timeout");
}

#[tokio::test]
async fn test_blpop_wrong_type() {
    // BLPOP on a non-list key should return WRONGTYPE error (matches Redis)
    let db = Db::open_memory().unwrap();

    // Create a string key
    db.set("stringkey", b"value", None).unwrap();

    // BLPOP should fail with WRONGTYPE error
    let result = db.blpop(&["stringkey"], 0.1).await;
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("WRONGTYPE") || err.to_string().contains("wrong type"),
        "Expected WRONGTYPE error, got: {}", err
    );
}

#[tokio::test]
async fn test_blpop_nonexistent_key() {
    // BLPOP on a non-existent key should timeout (key is skipped as if empty)
    let db = Db::open_memory().unwrap();

    let start = std::time::Instant::now();
    let result = db.blpop(&["doesnt_exist"], 0.2).await.unwrap();
    let elapsed = start.elapsed();

    assert!(result.is_none());
    assert!(elapsed.as_millis() >= 180, "Should wait for timeout");
}

#[tokio::test]
async fn test_blpop_mixed_keys() {
    // Mix of existing empty, existing with data, and non-existing keys
    let db = Db::open_memory().unwrap();

    // Create an empty list (LPUSH then LPOP)
    db.rpush("emptylist", &[b"temp"]).unwrap();
    db.lpop("emptylist", Some(1)).unwrap();

    // Create a list with data
    db.rpush("hasdata", &[b"real_value"]).unwrap();

    // noexist doesn't exist

    // Should skip emptylist and noexist, return from hasdata
    let result = db.blpop(&["emptylist", "noexist", "hasdata"], 1.0).await.unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "hasdata");
    assert_eq!(value, b"real_value".to_vec());
}

// ============================================
// BLPOP_SYNC / BRPOP_SYNC Tests (Session 35.1)
// ============================================

#[test]
fn test_blpop_sync_immediate_data() {
    // Data already in list - returns immediately without blocking
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"first", b"second"]).unwrap();

    let result = db.blpop_sync(&["mylist"], 1.0).unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "mylist");
    assert_eq!(value, b"first".to_vec());

    // Second pop should get second value
    let result2 = db.blpop_sync(&["mylist"], 1.0).unwrap();
    assert!(result2.is_some());
    let (key2, value2) = result2.unwrap();
    assert_eq!(key2, "mylist");
    assert_eq!(value2, b"second".to_vec());
}

#[test]
fn test_blpop_sync_timeout() {
    // Empty list - should timeout and return None
    let db = Db::open_memory().unwrap();

    let start = std::time::Instant::now();
    let result = db.blpop_sync(&["emptylist"], 0.2).unwrap();
    let elapsed = start.elapsed();

    assert!(result.is_none());
    // Should have waited at least ~200ms
    assert!(elapsed.as_millis() >= 180, "Should wait for timeout, elapsed: {:?}", elapsed);
}

#[test]
fn test_blpop_sync_multiprocess() {
    // Test cross-process coordination via shared SQLite file
    // Create a temp file for the database
    let temp_dir = std::env::temp_dir();
    let db_path = temp_dir.join(format!("redlite_multiprocess_test_{}.db", std::process::id()));
    let db_path_str = db_path.to_str().unwrap();

    // Clean up any previous test run
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-shm", db_path_str));
    let _ = std::fs::remove_file(format!("{}-wal", db_path_str));

    // Open db in parent process
    let db = Db::open(db_path_str).unwrap();

    // Spawn child process that will push after a delay
    // Using a simple Rust one-liner via cargo script or direct exec
    // For simplicity, we'll use a thread to simulate the "other process" behavior
    // In a real scenario with separate processes, the SQLite polling will detect changes
    let db_path_clone = db_path.clone();
    let pusher = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(100));
        // Open the same db file in a "separate context"
        let db2 = Db::open(db_path_clone.to_str().unwrap()).unwrap();
        // Retry rpush: shared-cache mode can return SQLITE_LOCKED (not handled by busy_timeout)
        for attempt in 0..20 {
            match db2.rpush("crossproc", &[b"from_other_process"]) {
                Ok(_) => return,
                Err(_) if attempt < 19 => {
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
                Err(e) => panic!("rpush failed after retries: {}", e),
            }
        }
    });

    let start = std::time::Instant::now();
    let result = db.blpop_sync(&["crossproc"], 2.0).unwrap();
    let elapsed = start.elapsed();

    pusher.join().unwrap();

    assert!(result.is_some(), "Should have received data from other thread/process");
    let (key, value) = result.unwrap();
    assert_eq!(key, "crossproc");
    assert_eq!(value, b"from_other_process".to_vec());
    // Should have returned after the push (~100ms), not at timeout (2s)
    assert!(elapsed.as_millis() < 1500, "Should return before timeout, elapsed: {:?}", elapsed);

    // Cleanup
    drop(db);
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-shm", db_path_str));
    let _ = std::fs::remove_file(format!("{}-wal", db_path_str));
}

#[test]
fn test_brpop_sync_basic() {
    // BRPOP pops from the right (tail) of list
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"first", b"second", b"third"]).unwrap();

    // BRPOP should get "third" (rightmost)
    let result = db.brpop_sync(&["mylist"], 1.0).unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "mylist");
    assert_eq!(value, b"third".to_vec());

    // Next should get "second"
    let result2 = db.brpop_sync(&["mylist"], 1.0).unwrap();
    assert!(result2.is_some());
    let (key2, value2) = result2.unwrap();
    assert_eq!(key2, "mylist");
    assert_eq!(value2, b"second".to_vec());
}

#[test]
fn test_blpop_sync_multiple_keys() {
    // Multiple keys - first non-empty key wins
    let db = Db::open_memory().unwrap();

    // Only second key has data
    db.rpush("list2", &[b"value2"]).unwrap();

    let result = db.blpop_sync(&["list1", "list2", "list3"], 1.0).unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "list2");
    assert_eq!(value, b"value2".to_vec());
}

#[test]
fn test_blpop_sync_wrong_type() {
    // BLPOP on a non-list key should return WRONGTYPE error
    let db = Db::open_memory().unwrap();

    // Create a string key
    db.set("stringkey", b"value", None).unwrap();

    // BLPOP should fail with WRONGTYPE error
    let result = db.blpop_sync(&["stringkey"], 0.1);
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("WRONGTYPE") || err.to_string().contains("wrong type"),
        "Expected WRONGTYPE error, got: {}", err
    );
}

#[test]
fn test_brpop_sync_timeout() {
    // Empty list - should timeout and return None
    let db = Db::open_memory().unwrap();

    let start = std::time::Instant::now();
    let result = db.brpop_sync(&["emptylist"], 0.2).unwrap();
    let elapsed = start.elapsed();

    assert!(result.is_none());
    // Should have waited at least ~200ms
    assert!(elapsed.as_millis() >= 180, "Should wait for timeout, elapsed: {:?}", elapsed);
}

// ========================================================================
// JSON Command Tests (Session 51)
// ========================================================================

#[test]
fn test_json_set_get_root() {
    let db = Db::open_memory().unwrap();

    // Set a simple JSON object at root
    assert!(db.json_set("mykey", "$", r#"{"name":"John","age":30}"#, false, false).unwrap());

    // Get entire document
    let result = db.json_get("mykey", &[]).unwrap().unwrap();
    assert!(result.contains("John"));
    assert!(result.contains("30"));
}

#[test]
fn test_json_set_get_various_types() {
    let db = Db::open_memory().unwrap();

    // String
    assert!(db.json_set("str", "$", r#""hello world""#, false, false).unwrap());
    assert_eq!(db.json_get("str", &[]).unwrap().unwrap(), r#""hello world""#);

    // Number (integer)
    assert!(db.json_set("int", "$", "42", false, false).unwrap());
    assert_eq!(db.json_get("int", &[]).unwrap().unwrap(), "42");

    // Number (float)
    assert!(db.json_set("float", "$", "3.14159", false, false).unwrap());
    assert_eq!(db.json_get("float", &[]).unwrap().unwrap(), "3.14159");

    // Boolean
    assert!(db.json_set("bool", "$", "true", false, false).unwrap());
    assert_eq!(db.json_get("bool", &[]).unwrap().unwrap(), "true");

    // Null
    assert!(db.json_set("null", "$", "null", false, false).unwrap());
    assert_eq!(db.json_get("null", &[]).unwrap().unwrap(), "null");

    // Array
    assert!(db.json_set("arr", "$", r#"[1,2,3,"four"]"#, false, false).unwrap());
    let arr = db.json_get("arr", &[]).unwrap().unwrap();
    assert!(arr.contains("["));
    assert!(arr.contains("four"));

    // Nested object
    assert!(db.json_set("nested", "$", r#"{"a":{"b":{"c":123}}}"#, false, false).unwrap());
    let nested = db.json_get("nested", &["$.a.b.c"]).unwrap().unwrap();
    assert_eq!(nested, "123");
}

#[test]
fn test_json_set_nested_path() {
    let db = Db::open_memory().unwrap();

    // Set root object first
    assert!(db.json_set("obj", "$", r#"{"user":{}}"#, false, false).unwrap());

    // Set nested field
    assert!(db.json_set("obj", "$.user.name", r#""Alice""#, false, false).unwrap());
    let name = db.json_get("obj", &["$.user.name"]).unwrap().unwrap();
    assert_eq!(name, r#""Alice""#);

    // Set another nested field
    assert!(db.json_set("obj", "$.user.age", "25", false, false).unwrap());
    let age = db.json_get("obj", &["$.user.age"]).unwrap().unwrap();
    assert_eq!(age, "25");

    // Verify full document
    let doc = db.json_get("obj", &[]).unwrap().unwrap();
    assert!(doc.contains("Alice"));
    assert!(doc.contains("25"));
}

#[test]
fn test_json_set_creates_path() {
    let db = Db::open_memory().unwrap();

    // Set nested path on non-existent key (should create empty object first)
    assert!(db.json_set("newobj", "$.a.b.c", "123", false, false).unwrap());
    let result = db.json_get("newobj", &["$.a.b.c"]).unwrap().unwrap();
    assert_eq!(result, "123");
}

#[test]
fn test_json_set_nx_option() {
    let db = Db::open_memory().unwrap();

    // NX: Set only if key doesn't exist
    assert!(db.json_set("nxkey", "$", r#"{"val":1}"#, true, false).unwrap());

    // Try to set again with NX - should fail
    assert!(!db.json_set("nxkey", "$", r#"{"val":2}"#, true, false).unwrap());

    // Verify original value
    let result = db.json_get("nxkey", &[]).unwrap().unwrap();
    assert!(result.contains("1"));
    assert!(!result.contains("2"));
}

#[test]
fn test_json_set_xx_option() {
    let db = Db::open_memory().unwrap();

    // XX: Set only if key exists - should fail on new key
    assert!(!db.json_set("xxkey", "$", r#"{"val":1}"#, false, true).unwrap());

    // Verify key doesn't exist
    assert!(db.json_get("xxkey", &[]).unwrap().is_none());

    // Create the key first
    assert!(db.json_set("xxkey", "$", r#"{"val":1}"#, false, false).unwrap());

    // Now XX should work
    assert!(db.json_set("xxkey", "$", r#"{"val":2}"#, false, true).unwrap());

    // Verify updated value
    let result = db.json_get("xxkey", &[]).unwrap().unwrap();
    assert!(result.contains("2"));
}

#[test]
fn test_json_get_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    // Get non-existent key
    assert!(db.json_get("nonexistent", &[]).unwrap().is_none());
}

#[test]
fn test_json_get_nonexistent_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1}"#, false, false).unwrap());

    // Get non-existent path
    assert!(db.json_get("obj", &["$.b"]).unwrap().is_none());
    assert!(db.json_get("obj", &["$.a.b.c"]).unwrap().is_none());
}

#[test]
fn test_json_get_multiple_paths() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2,"c":{"d":3}}"#, false, false).unwrap());

    // Get multiple paths
    let result = db.json_get("obj", &["$.a", "$.b", "$.c.d"]).unwrap().unwrap();
    assert!(result.contains("1"));
    assert!(result.contains("2"));
    assert!(result.contains("3"));
}

#[test]
fn test_json_get_path_formats() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"foo":{"bar":42}}"#, false, false).unwrap());

    // Test different path formats
    assert_eq!(db.json_get("obj", &["$"]).unwrap().unwrap(), db.json_get("obj", &[]).unwrap().unwrap());
    assert_eq!(db.json_get("obj", &["$.foo.bar"]).unwrap().unwrap(), "42");
    assert_eq!(db.json_get("obj", &[".foo.bar"]).unwrap().unwrap(), "42");
}

#[test]
fn test_json_del_entire_key() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("delkey", "$", r#"{"a":1}"#, false, false).unwrap());
    assert!(db.json_get("delkey", &[]).unwrap().is_some());

    // Delete entire key
    assert_eq!(db.json_del("delkey", None).unwrap(), 1);

    // Verify key is gone
    assert!(db.json_get("delkey", &[]).unwrap().is_none());
}

#[test]
fn test_json_del_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2,"c":3}"#, false, false).unwrap());

    // Delete field b
    assert_eq!(db.json_del("obj", Some("$.b")).unwrap(), 1);

    // Verify b is gone but a and c remain
    let result = db.json_get("obj", &[]).unwrap().unwrap();
    assert!(result.contains("\"a\""));
    assert!(!result.contains("\"b\""));
    assert!(result.contains("\"c\""));
}

#[test]
fn test_json_del_nested_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":{"b":{"c":1,"d":2}}}"#, false, false).unwrap());

    // Delete nested field c
    assert_eq!(db.json_del("obj", Some("$.a.b.c")).unwrap(), 1);

    // Verify c is gone but d remains
    let result = db.json_get("obj", &["$.a.b"]).unwrap().unwrap();
    assert!(!result.contains("\"c\""));
    assert!(result.contains("\"d\""));
}

#[test]
fn test_json_del_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    // Delete non-existent key
    assert_eq!(db.json_del("nonexistent", None).unwrap(), 0);
}

#[test]
fn test_json_del_nonexistent_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1}"#, false, false).unwrap());

    // Delete non-existent path
    assert_eq!(db.json_del("obj", Some("$.b")).unwrap(), 0);
}

#[test]
fn test_json_type_various_types() {
    let db = Db::open_memory().unwrap();

    // Object
    assert!(db.json_set("obj", "$", r#"{"a":1}"#, false, false).unwrap());
    assert_eq!(db.json_type("obj", None).unwrap().unwrap(), "object");

    // Array
    assert!(db.json_set("arr", "$", "[1,2,3]", false, false).unwrap());
    assert_eq!(db.json_type("arr", None).unwrap().unwrap(), "array");

    // String
    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    assert_eq!(db.json_type("str", None).unwrap().unwrap(), "string");

    // Integer
    assert!(db.json_set("int", "$", "42", false, false).unwrap());
    assert_eq!(db.json_type("int", None).unwrap().unwrap(), "integer");

    // Float
    assert!(db.json_set("float", "$", "3.14", false, false).unwrap());
    assert_eq!(db.json_type("float", None).unwrap().unwrap(), "number");

    // Boolean
    assert!(db.json_set("bool", "$", "true", false, false).unwrap());
    assert_eq!(db.json_type("bool", None).unwrap().unwrap(), "boolean");

    // Null
    assert!(db.json_set("null", "$", "null", false, false).unwrap());
    assert_eq!(db.json_type("null", None).unwrap().unwrap(), "null");
}

#[test]
fn test_json_type_at_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("complex", "$", r#"{"str":"hello","num":42,"arr":[1,2],"obj":{"a":1},"bool":true,"null":null}"#, false, false).unwrap());

    assert_eq!(db.json_type("complex", Some("$.str")).unwrap().unwrap(), "string");
    assert_eq!(db.json_type("complex", Some("$.num")).unwrap().unwrap(), "integer");
    assert_eq!(db.json_type("complex", Some("$.arr")).unwrap().unwrap(), "array");
    assert_eq!(db.json_type("complex", Some("$.obj")).unwrap().unwrap(), "object");
    assert_eq!(db.json_type("complex", Some("$.bool")).unwrap().unwrap(), "boolean");
    assert_eq!(db.json_type("complex", Some("$.null")).unwrap().unwrap(), "null");
}

#[test]
fn test_json_type_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_type("nonexistent", None).unwrap().is_none());
}

#[test]
fn test_json_type_nonexistent_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1}"#, false, false).unwrap());
    assert!(db.json_type("obj", Some("$.b")).unwrap().is_none());
}

#[test]
fn test_json_wrong_type_error() {
    let db = Db::open_memory().unwrap();

    // Set a string key
    db.set("strkey", b"hello", None).unwrap();

    // Try JSON operations on string key
    assert!(matches!(db.json_get("strkey", &[]), Err(KvError::WrongType)));
    assert!(matches!(db.json_set("strkey", "$", "123", false, false), Err(KvError::WrongType)));
    assert!(matches!(db.json_del("strkey", None), Err(KvError::WrongType)));
    assert!(matches!(db.json_type("strkey", None), Err(KvError::WrongType)));
}

#[test]
fn test_json_type_command_returns_rejson_rl() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("jsonkey", "$", r#"{"a":1}"#, false, false).unwrap());

    // TYPE command should return KeyType::Json for JSON keys
    let key_type = db.key_type("jsonkey").unwrap().unwrap();
    assert_eq!(key_type, KeyType::Json);
    // as_str() should return "ReJSON-RL"
    assert_eq!(key_type.as_str(), "ReJSON-RL");
}

#[test]
fn test_json_array_operations() {
    let db = Db::open_memory().unwrap();

    // Set an object with an array
    assert!(db.json_set("obj", "$", r#"{"items":[1, 2, 3]}"#, false, false).unwrap());

    // Get array from object
    let items = db.json_get("obj", &["$.items"]).unwrap().unwrap();
    assert!(items.contains("1"));
    assert!(items.contains("2"));
    assert!(items.contains("3"));

    // Test array inside object with index access (using dot notation)
    assert!(db.json_set("obj2", "$", r#"{"data":{"values":[10,20,30]}}"#, false, false).unwrap());
    let values = db.json_get("obj2", &["$.data.values"]).unwrap().unwrap();
    assert!(values.contains("10"));

    // Modify nested field in object containing array
    assert!(db.json_set("obj", "$.items", "[4, 5, 6]", false, false).unwrap());
    let updated = db.json_get("obj", &["$.items"]).unwrap().unwrap();
    assert!(updated.contains("4"));
    assert!(!updated.contains("1")); // original values should be gone
}

#[test]
fn test_json_complex_nested_structure() {
    let db = Db::open_memory().unwrap();

    let complex_json = r#"{
        "user": {
            "name": "John Doe",
            "age": 30,
            "email": "john@example.com",
            "addresses": [
                {"type": "home", "city": "NYC"},
                {"type": "work", "city": "Boston"}
            ],
            "metadata": {
                "created": "2024-01-01",
                "flags": {"active": true, "premium": false}
            }
        }
    }"#;

    assert!(db.json_set("user", "$", complex_json, false, false).unwrap());

    // Test various nested paths
    assert_eq!(db.json_get("user", &["$.user.name"]).unwrap().unwrap(), r#""John Doe""#);
    assert_eq!(db.json_get("user", &["$.user.age"]).unwrap().unwrap(), "30");

    // Get addresses array
    let addresses = db.json_get("user", &["$.user.addresses"]).unwrap().unwrap();
    assert!(addresses.contains("NYC"));
    assert!(addresses.contains("Boston"));

    // Deeply nested boolean
    let active = db.json_get("user", &["$.user.metadata.flags.active"]).unwrap().unwrap();
    assert_eq!(active, "true");
}

#[test]
fn test_json_update_overwrites() {
    let db = Db::open_memory().unwrap();

    // Set initial value
    assert!(db.json_set("key", "$", r#"{"a":1,"b":2}"#, false, false).unwrap());

    // Overwrite with different structure
    assert!(db.json_set("key", "$", r#"{"x":10}"#, false, false).unwrap());

    // Verify old fields are gone
    let result = db.json_get("key", &[]).unwrap().unwrap();
    assert!(!result.contains("\"a\""));
    assert!(!result.contains("\"b\""));
    assert!(result.contains("\"x\""));
    assert!(result.contains("10"));
}

#[test]
fn test_json_path_normalization() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"foo":{"bar":42}}"#, false, false).unwrap());

    // All these should return the same value
    let v1 = db.json_get("obj", &["$.foo.bar"]).unwrap().unwrap();
    let v2 = db.json_get("obj", &[".foo.bar"]).unwrap().unwrap();
    let v3 = db.json_get("obj", &["foo.bar"]).unwrap().unwrap();

    assert_eq!(v1, "42");
    assert_eq!(v2, "42");
    assert_eq!(v3, "42");
}

#[test]
fn test_json_empty_document() {
    let db = Db::open_memory().unwrap();

    // Empty object
    assert!(db.json_set("empty_obj", "$", "{}", false, false).unwrap());
    assert_eq!(db.json_get("empty_obj", &[]).unwrap().unwrap(), "{}");
    assert_eq!(db.json_type("empty_obj", None).unwrap().unwrap(), "object");

    // Empty array
    assert!(db.json_set("empty_arr", "$", "[]", false, false).unwrap());
    assert_eq!(db.json_get("empty_arr", &[]).unwrap().unwrap(), "[]");
    assert_eq!(db.json_type("empty_arr", None).unwrap().unwrap(), "array");
}

#[test]
fn test_json_special_characters() {
    let db = Db::open_memory().unwrap();

    // Test with special characters in strings
    let json_with_special = r#"{"msg":"Hello \"World\"!","path":"C:\\Users\\test","newline":"line1\nline2"}"#;
    assert!(db.json_set("special", "$", json_with_special, false, false).unwrap());

    let result = db.json_get("special", &["$.msg"]).unwrap().unwrap();
    assert!(result.contains("World"));
}

#[test]
fn test_json_unicode() {
    let db = Db::open_memory().unwrap();

    // Test with Unicode characters
    let unicode_json = r#"{"greeting":"你好世界","emoji":"🎉","name":"Müller"}"#;
    assert!(db.json_set("unicode", "$", unicode_json, false, false).unwrap());

    let greeting = db.json_get("unicode", &["$.greeting"]).unwrap().unwrap();
    assert!(greeting.contains("你好世界"));

    let emoji = db.json_get("unicode", &["$.emoji"]).unwrap().unwrap();
    assert!(emoji.contains("🎉"));
}

#[test]
fn test_json_large_numbers() {
    let db = Db::open_memory().unwrap();

    // Test with large numbers
    let large_json = r#"{"big_int":9223372036854775807,"small_int":-9223372036854775808,"big_float":1.7976931348623157e308}"#;
    assert!(db.json_set("numbers", "$", large_json, false, false).unwrap());

    assert_eq!(db.json_type("numbers", Some("$.big_int")).unwrap().unwrap(), "integer");
    assert_eq!(db.json_type("numbers", Some("$.big_float")).unwrap().unwrap(), "number");
}

#[test]
fn test_json_invalid_json_error() {
    let db = Db::open_memory().unwrap();

    // Invalid JSON should return error
    assert!(db.json_set("invalid", "$", "not valid json", false, false).is_err());
    assert!(db.json_set("invalid", "$", "{missing: quotes}", false, false).is_err());
    assert!(db.json_set("invalid", "$", "[1, 2,]", false, false).is_err());
}

#[test]
fn test_json_exists_and_del_interaction() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("key", "$", r#"{"a":1}"#, false, false).unwrap());

    // Key should exist
    assert!(db.exists(&["key"]).unwrap() == 1);

    // Delete the key via JSON.DEL
    assert_eq!(db.json_del("key", None).unwrap(), 1);

    // Key should not exist
    assert!(db.exists(&["key"]).unwrap() == 0);
}

#[test]
fn test_json_multiple_keys() {
    let db = Db::open_memory().unwrap();

    // Set multiple JSON keys
    for i in 0..10 {
        let json = format!(r#"{{"id":{},"name":"item{}"}}"#, i, i);
        assert!(db.json_set(&format!("item:{}", i), "$", &json, false, false).unwrap());
    }

    // Verify all keys
    for i in 0..10 {
        let result = db.json_get(&format!("item:{}", i), &["$.id"]).unwrap().unwrap();
        assert_eq!(result, i.to_string());
    }
}

#[test]
fn test_json_mget_basic() {
    let db = Db::open_memory().unwrap();

    // Set up test data
    assert!(db.json_set("user:1", "$", r#"{"name":"Alice","age":30}"#, false, false).unwrap());
    assert!(db.json_set("user:2", "$", r#"{"name":"Bob","age":25}"#, false, false).unwrap());
    assert!(db.json_set("user:3", "$", r#"{"name":"Charlie","age":35}"#, false, false).unwrap());

    // MGET names from all keys
    let results = db.json_mget(&["user:1", "user:2", "user:3"], "$.name").unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].as_ref().unwrap(), r#""Alice""#);
    assert_eq!(results[1].as_ref().unwrap(), r#""Bob""#);
    assert_eq!(results[2].as_ref().unwrap(), r#""Charlie""#);

    // MGET ages from all keys
    let age_results = db.json_mget(&["user:1", "user:2", "user:3"], "$.age").unwrap();
    assert_eq!(age_results[0].as_ref().unwrap(), "30");
    assert_eq!(age_results[1].as_ref().unwrap(), "25");
    assert_eq!(age_results[2].as_ref().unwrap(), "35");
}

#[test]
fn test_json_mget_with_missing_keys() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("key1", "$", r#"{"value":1}"#, false, false).unwrap());
    assert!(db.json_set("key3", "$", r#"{"value":3}"#, false, false).unwrap());

    // key2 doesn't exist
    let results = db.json_mget(&["key1", "key2", "key3"], "$.value").unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].as_ref().unwrap(), "1");
    assert!(results[1].is_none()); // key2 doesn't exist
    assert_eq!(results[2].as_ref().unwrap(), "3");
}

#[test]
fn test_json_mget_with_missing_paths() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj1", "$", r#"{"a":1}"#, false, false).unwrap());
    assert!(db.json_set("obj2", "$", r#"{"b":2}"#, false, false).unwrap());
    assert!(db.json_set("obj3", "$", r#"{"a":3}"#, false, false).unwrap());

    // Only obj1 and obj3 have $.a
    let results = db.json_mget(&["obj1", "obj2", "obj3"], "$.a").unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].as_ref().unwrap(), "1");
    assert!(results[1].is_none()); // obj2 doesn't have $.a
    assert_eq!(results[2].as_ref().unwrap(), "3");
}

#[test]
fn test_json_mget_root_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("k1", "$", r#"{"x":1}"#, false, false).unwrap());
    assert!(db.json_set("k2", "$", r#"{"y":2}"#, false, false).unwrap());

    // Get entire documents
    let results = db.json_mget(&["k1", "k2"], "$").unwrap();
    assert!(results[0].as_ref().unwrap().contains("\"x\":1"));
    assert!(results[1].as_ref().unwrap().contains("\"y\":2"));
}

#[test]
fn test_json_mget_single_key() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("single", "$", r#"{"val":42}"#, false, false).unwrap());

    let results = db.json_mget(&["single"], "$.val").unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].as_ref().unwrap(), "42");
}

#[test]
fn test_json_mset_basic() {
    let db = Db::open_memory().unwrap();

    // Set multiple key/path/value triplets
    let triplets = vec![
        ("user:1", "$", r#"{"name":"Alice"}"#),
        ("user:2", "$", r#"{"name":"Bob"}"#),
        ("user:3", "$", r#"{"name":"Charlie"}"#),
    ];
    db.json_mset(&triplets).unwrap();

    // Verify all were set
    assert_eq!(db.json_get("user:1", &["$.name"]).unwrap().unwrap(), r#""Alice""#);
    assert_eq!(db.json_get("user:2", &["$.name"]).unwrap().unwrap(), r#""Bob""#);
    assert_eq!(db.json_get("user:3", &["$.name"]).unwrap().unwrap(), r#""Charlie""#);
}

#[test]
fn test_json_mset_nested_paths() {
    let db = Db::open_memory().unwrap();

    // Create base objects first
    assert!(db.json_set("obj1", "$", r#"{"user":{}}"#, false, false).unwrap());
    assert!(db.json_set("obj2", "$", r#"{"user":{}}"#, false, false).unwrap());

    // Set nested paths with MSET
    let triplets = vec![
        ("obj1", "$.user.name", r#""Alice""#),
        ("obj2", "$.user.name", r#""Bob""#),
    ];
    db.json_mset(&triplets).unwrap();

    assert_eq!(db.json_get("obj1", &["$.user.name"]).unwrap().unwrap(), r#""Alice""#);
    assert_eq!(db.json_get("obj2", &["$.user.name"]).unwrap().unwrap(), r#""Bob""#);
}

#[test]
fn test_json_mset_overwrites() {
    let db = Db::open_memory().unwrap();

    // Set initial values
    assert!(db.json_set("key", "$", r#"{"old":"value"}"#, false, false).unwrap());

    // Overwrite with MSET
    let triplets = vec![("key", "$", r#"{"new":"value"}"#)];
    db.json_mset(&triplets).unwrap();

    let result = db.json_get("key", &[]).unwrap().unwrap();
    assert!(!result.contains("old"));
    assert!(result.contains("new"));
}

#[test]
fn test_json_mset_empty() {
    let db = Db::open_memory().unwrap();

    // Empty triplets should be a no-op
    let triplets: Vec<(&str, &str, &str)> = vec![];
    db.json_mset(&triplets).unwrap();
}

#[test]
fn test_json_mset_creates_new_keys() {
    let db = Db::open_memory().unwrap();

    // All keys are new
    let triplets = vec![
        ("new1", "$", r#"{"id":1}"#),
        ("new2", "$", r#"{"id":2}"#),
    ];
    db.json_mset(&triplets).unwrap();

    assert_eq!(db.json_get("new1", &["$.id"]).unwrap().unwrap(), "1");
    assert_eq!(db.json_get("new2", &["$.id"]).unwrap().unwrap(), "2");
}

#[test]
fn test_json_mset_mixed_new_and_existing() {
    let db = Db::open_memory().unwrap();

    // Create one key
    assert!(db.json_set("existing", "$", r#"{"val":0}"#, false, false).unwrap());

    // MSET with mix of new and existing
    let triplets = vec![
        ("existing", "$", r#"{"val":100}"#),
        ("brand_new", "$", r#"{"val":200}"#),
    ];
    db.json_mset(&triplets).unwrap();

    assert_eq!(db.json_get("existing", &["$.val"]).unwrap().unwrap(), "100");
    assert_eq!(db.json_get("brand_new", &["$.val"]).unwrap().unwrap(), "200");
}

// ========================================================================
// JSON Phase 3: Manipulation Command Tests
// ========================================================================

#[test]
fn test_json_merge_basic() {
    let db = Db::open_memory().unwrap();

    // Set initial document
    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2}"#, false, false).unwrap());

    // Merge new fields
    assert!(db.json_merge("obj", "$", r#"{"c":3,"d":4}"#).unwrap());

    let result = db.json_get("obj", &[]).unwrap().unwrap();
    assert!(result.contains("\"a\":1"));
    assert!(result.contains("\"b\":2"));
    assert!(result.contains("\"c\":3"));
    assert!(result.contains("\"d\":4"));
}

#[test]
fn test_json_merge_overwrite() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2}"#, false, false).unwrap());

    // Merge with overwriting field
    assert!(db.json_merge("obj", "$", r#"{"a":100}"#).unwrap());

    assert_eq!(db.json_get("obj", &["$.a"]).unwrap().unwrap(), "100");
    assert_eq!(db.json_get("obj", &["$.b"]).unwrap().unwrap(), "2");
}

#[test]
fn test_json_merge_delete_with_null() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2,"c":3}"#, false, false).unwrap());

    // Delete field b with null
    assert!(db.json_merge("obj", "$", r#"{"b":null}"#).unwrap());

    let result = db.json_get("obj", &[]).unwrap().unwrap();
    assert!(result.contains("\"a\":1"));
    assert!(!result.contains("\"b\""));
    assert!(result.contains("\"c\":3"));
}

#[test]
fn test_json_merge_nested() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"user":{"name":"Alice","age":30}}"#, false, false).unwrap());

    // Merge at nested path
    assert!(db.json_merge("obj", "$.user", r#"{"city":"NYC"}"#).unwrap());

    assert_eq!(db.json_get("obj", &["$.user.name"]).unwrap().unwrap(), r#""Alice""#);
    assert_eq!(db.json_get("obj", &["$.user.city"]).unwrap().unwrap(), r#""NYC""#);
}

#[test]
fn test_json_merge_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    // JSON.MERGE should create the key if it doesn't exist (Redis 7.x behavior)
    let result = db.json_merge("nonexistent", "$", r#"{"a":1}"#);
    assert!(result.is_ok());
    let val = db.json_get("nonexistent", &["$"]).unwrap();
    assert_eq!(val, Some(r#"{"a":1}"#.to_string()));
}

#[test]
fn test_json_clear_object() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2,"c":3}"#, false, false).unwrap());

    let cleared = db.json_clear("obj", None).unwrap();
    assert_eq!(cleared, 1);

    assert_eq!(db.json_get("obj", &[]).unwrap().unwrap(), "{}");
}

#[test]
fn test_json_clear_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", "[1,2,3,4,5]", false, false).unwrap());

    let cleared = db.json_clear("arr", None).unwrap();
    assert_eq!(cleared, 1);

    assert_eq!(db.json_get("arr", &[]).unwrap().unwrap(), "[]");
}

#[test]
fn test_json_clear_nested_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"data":{"items":[1,2,3]}}"#, false, false).unwrap());

    let cleared = db.json_clear("obj", Some("$.data.items")).unwrap();
    assert_eq!(cleared, 1);

    assert_eq!(db.json_get("obj", &["$.data.items"]).unwrap().unwrap(), "[]");
}

#[test]
fn test_json_clear_already_empty() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("empty", "$", "{}", false, false).unwrap());

    let cleared = db.json_clear("empty", None).unwrap();
    assert_eq!(cleared, 0); // Already empty
}

#[test]
fn test_json_clear_noncontainer() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());

    let cleared = db.json_clear("str", None).unwrap();
    assert_eq!(cleared, 0); // Can't clear a string
}

#[test]
fn test_json_toggle_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"active":true}"#, false, false).unwrap());

    let result = db.json_toggle("obj", "$.active").unwrap();
    assert_eq!(result, vec![false]);

    assert_eq!(db.json_get("obj", &["$.active"]).unwrap().unwrap(), "false");

    // Toggle again
    let result = db.json_toggle("obj", "$.active").unwrap();
    assert_eq!(result, vec![true]);

    assert_eq!(db.json_get("obj", &["$.active"]).unwrap().unwrap(), "true");
}

#[test]
fn test_json_toggle_root_boolean() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("bool", "$", "false", false, false).unwrap());

    let result = db.json_toggle("bool", "$").unwrap();
    assert_eq!(result, vec![true]);

    assert_eq!(db.json_get("bool", &[]).unwrap().unwrap(), "true");
}

#[test]
fn test_json_toggle_non_boolean() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"val":42}"#, false, false).unwrap());

    let result = db.json_toggle("obj", "$.val");
    assert!(result.is_err()); // Can't toggle a number
}

#[test]
fn test_json_toggle_nested() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"settings":{"enabled":false}}"#, false, false).unwrap());

    let result = db.json_toggle("obj", "$.settings.enabled").unwrap();
    assert_eq!(result, vec![true]);

    assert_eq!(db.json_get("obj", &["$.settings.enabled"]).unwrap().unwrap(), "true");
}

#[test]
fn test_json_numincrby_integer() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"count":10}"#, false, false).unwrap());

    let result = db.json_numincrby("obj", "$.count", 5.0).unwrap();
    assert_eq!(result, "15");

    assert_eq!(db.json_get("obj", &["$.count"]).unwrap().unwrap(), "15");
}

#[test]
fn test_json_numincrby_negative() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"val":100}"#, false, false).unwrap());

    let result = db.json_numincrby("obj", "$.val", -30.0).unwrap();
    assert_eq!(result, "70");
}

#[test]
fn test_json_numincrby_float() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"price":9.99}"#, false, false).unwrap());

    let result = db.json_numincrby("obj", "$.price", 0.01).unwrap();
    // Float arithmetic - should be close to 10.0
    let val: f64 = result.parse().unwrap();
    assert!((val - 10.0).abs() < 0.001);
}

#[test]
fn test_json_numincrby_root() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("num", "$", "42", false, false).unwrap());

    let result = db.json_numincrby("num", "$", 8.0).unwrap();
    assert_eq!(result, "50");
}

#[test]
fn test_json_numincrby_non_number() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"name":"Alice"}"#, false, false).unwrap());

    let result = db.json_numincrby("obj", "$.name", 1.0);
    assert!(result.is_err()); // Can't increment a string
}

#[test]
fn test_json_numincrby_nested() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"stats":{"score":100}}"#, false, false).unwrap());

    let result = db.json_numincrby("obj", "$.stats.score", 50.0).unwrap();
    assert_eq!(result, "150");
}

// ========================================================================
// JSON Phase 4: String Command Tests
// ========================================================================

#[test]
fn test_json_strappend_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""Hello""#, false, false).unwrap());

    let new_len = db.json_strappend("str", None, r#"" World""#).unwrap();
    assert_eq!(new_len, 11); // "Hello World" = 11 chars

    assert_eq!(db.json_get("str", &[]).unwrap().unwrap(), r#""Hello World""#);
}

#[test]
fn test_json_strappend_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"greeting":"Hello"}"#, false, false).unwrap());

    let new_len = db.json_strappend("obj", Some("$.greeting"), r#"" World""#).unwrap();
    assert_eq!(new_len, 11);

    assert_eq!(db.json_get("obj", &["$.greeting"]).unwrap().unwrap(), r#""Hello World""#);
}

#[test]
fn test_json_strappend_nested() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"user":{"name":"Alice"}}"#, false, false).unwrap());

    let new_len = db.json_strappend("obj", Some("$.user.name"), r#"" Smith""#).unwrap();
    assert_eq!(new_len, 11); // "Alice Smith"

    assert_eq!(db.json_get("obj", &["$.user.name"]).unwrap().unwrap(), r#""Alice Smith""#);
}

#[test]
fn test_json_strappend_empty_string() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""""#, false, false).unwrap());

    let new_len = db.json_strappend("str", None, r#""appended""#).unwrap();
    assert_eq!(new_len, 8);

    assert_eq!(db.json_get("str", &[]).unwrap().unwrap(), r#""appended""#);
}

#[test]
fn test_json_strappend_non_string() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("num", "$", "42", false, false).unwrap());

    let result = db.json_strappend("num", None, r#""text""#);
    assert!(result.is_err()); // Can't append to a number
}

#[test]
fn test_json_strappend_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let result = db.json_strappend("nonexistent", None, r#""text""#);
    assert!(result.is_err());
}

#[test]
fn test_json_strlen_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""Hello World""#, false, false).unwrap());

    let len = db.json_strlen("str", None).unwrap().unwrap();
    assert_eq!(len, 11);
}

#[test]
fn test_json_strlen_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"name":"Alice","city":"NYC"}"#, false, false).unwrap());

    let name_len = db.json_strlen("obj", Some("$.name")).unwrap().unwrap();
    assert_eq!(name_len, 5); // "Alice"

    let city_len = db.json_strlen("obj", Some("$.city")).unwrap().unwrap();
    assert_eq!(city_len, 3); // "NYC"
}

#[test]
fn test_json_strlen_empty_string() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("empty", "$", r#""""#, false, false).unwrap());

    let len = db.json_strlen("empty", None).unwrap().unwrap();
    assert_eq!(len, 0);
}

#[test]
fn test_json_strlen_nested() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"user":{"bio":"Software developer"}}"#, false, false).unwrap());

    let len = db.json_strlen("obj", Some("$.user.bio")).unwrap().unwrap();
    assert_eq!(len, 18); // "Software developer"
}

#[test]
fn test_json_strlen_non_string() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("num", "$", "42", false, false).unwrap());

    let result = db.json_strlen("num", None);
    assert!(result.is_err()); // Can't get length of a number
}

#[test]
fn test_json_strlen_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let len = db.json_strlen("nonexistent", None).unwrap();
    assert!(len.is_none());
}

#[test]
fn test_json_strlen_nonexistent_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":"test"}"#, false, false).unwrap());

    let len = db.json_strlen("obj", Some("$.b")).unwrap();
    assert!(len.is_none());
}

