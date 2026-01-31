//! Regression tests for JSON bug fixes
//! These tests would have caught each bug that was fixed in the JSON audit.

use crate::db::Db;

// ============================================================
// Issue #1: get_json_key_id should clean up expired keys
// ============================================================

#[test]
fn test_json_get_expired_key_cleanup() {
    let db = Db::open_memory().unwrap();

    // Set a JSON key
    assert!(db.json_set("k", "$", r#"{"a":1}"#, false, false).unwrap());

    // Set a very short TTL (1ms) and wait for it to expire
    db.pexpire("k", 1).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(10));

    // The key should now be gone
    let result = db.json_get("k", &[]).unwrap();
    assert!(result.is_none());

    // The expired row should have been cleaned up, so NX set should succeed
    assert!(db.json_set("k", "$", r#"{"b":2}"#, true, false).unwrap());
    let val = db.json_get("k", &["$.b"]).unwrap().unwrap();
    assert_eq!(val, "2");
}

// ============================================================
// Issue #5: json_arrindex negative stop semantics
// ============================================================

#[test]
fn test_json_arrindex_negative_stop() {
    let db = Db::open_memory().unwrap();
    db.json_set("arr", "$", "[1,2,3,4,5]", false, false).unwrap();

    // stop=-2 means search up to index len-2=3 (exclusive), so range [0,3)
    // Element 3 is at index 2, which is in range [0,3) -> found
    let idx = db.json_arrindex("arr", "$", "3", Some(0), Some(-2)).unwrap();
    assert_eq!(idx, 2);

    // Element 4 is at index 3, which is outside range [0,3) -> not found
    let idx = db.json_arrindex("arr", "$", "4", Some(0), Some(-2)).unwrap();
    assert_eq!(idx, -1);

    // stop=-1 means search up to index len-1=4 (exclusive), so range [0,4)
    // Element 4 is at index 3, which is in range [0,4) -> found
    let idx = db.json_arrindex("arr", "$", "4", Some(0), Some(-1)).unwrap();
    assert_eq!(idx, 3);
}

#[test]
fn test_json_arrindex_stop_zero_means_end() {
    let db = Db::open_memory().unwrap();
    db.json_set("arr", "$", "[1,2,3,4,5]", false, false).unwrap();

    // stop=0 means search to end of array
    let idx = db.json_arrindex("arr", "$", "5", Some(0), Some(0)).unwrap();
    assert_eq!(idx, 4);
}

// ============================================================
// Issue #16: json_merge should create key on missing
// ============================================================

#[test]
fn test_json_merge_creates_missing_key() {
    let db = Db::open_memory().unwrap();

    // Key doesn't exist - should be created
    let result = db.json_merge("newkey", "$", r#"{"x":10,"y":20}"#);
    assert!(result.is_ok());

    let val = db.json_get("newkey", &["$.x"]).unwrap().unwrap();
    assert_eq!(val, "10");

    let val = db.json_get("newkey", &["$.y"]).unwrap().unwrap();
    assert_eq!(val, "20");
}

#[test]
fn test_json_merge_creates_and_then_merges() {
    let db = Db::open_memory().unwrap();

    // Create via merge
    db.json_merge("mk", "$", r#"{"a":1}"#).unwrap();

    // Merge more fields
    db.json_merge("mk", "$", r#"{"b":2}"#).unwrap();

    let val = db.json_get("mk", &["$.a"]).unwrap().unwrap();
    assert_eq!(val, "1");
    let val = db.json_get("mk", &["$.b"]).unwrap().unwrap();
    assert_eq!(val, "2");
}

// ============================================================
// Issue #6: json_arrtrim should not bump version on no-op
// ============================================================

#[test]
fn test_json_arrtrim_noop_no_version_bump() {
    let db = Db::open_memory().unwrap();
    db.json_set("arr", "$", "[1,2,3]", false, false).unwrap();

    let v1 = db.get_version("arr").unwrap();

    // Trim with range covering entire array -> no-op
    let new_len = db.json_arrtrim("arr", "$", 0, 2).unwrap();
    assert_eq!(new_len, 3);

    let v2 = db.get_version("arr").unwrap();
    assert_eq!(v1, v2, "version should not bump on no-op arrtrim");
}

// ============================================================
// Issue #2+7: json_mset atomicity
// ============================================================

#[test]
fn test_json_mset_atomic_rollback() {
    let db = Db::open_memory().unwrap();

    // Set an initial key to verify rollback
    db.json_set("k1", "$", r#""original""#, false, false).unwrap();

    // Attempt mset where 3rd triplet has invalid JSON -> should fail atomically
    let result = db.json_mset(&[
        ("k1", "$", r#""updated""#),
        ("k2", "$", r#"{"valid":true}"#),
        ("k3", "$", "not valid json{{{"),
    ]);
    assert!(result.is_err());

    // k1 should still have original value (rolled back)
    let val = db.json_get("k1", &[]).unwrap().unwrap();
    assert_eq!(val, r#""original""#);

    // k2 should not exist (rolled back)
    let val = db.json_get("k2", &[]).unwrap();
    assert!(val.is_none());
}

#[test]
fn test_json_mset_success_atomic() {
    let db = Db::open_memory().unwrap();

    // All valid triplets should succeed
    db.json_mset(&[
        ("a", "$", r#"{"x":1}"#),
        ("b", "$", r#"{"y":2}"#),
        ("c", "$", r#"{"z":3}"#),
    ]).unwrap();

    assert_eq!(db.json_get("a", &["$.x"]).unwrap().unwrap(), "1");
    assert_eq!(db.json_get("b", &["$.y"]).unwrap().unwrap(), "2");
    assert_eq!(db.json_get("c", &["$.z"]).unwrap().unwrap(), "3");
}

// ============================================================
// Issue #3+8+18: json_mget batch optimization
// ============================================================

#[test]
fn test_json_mget_batch_many_keys() {
    let db = Db::open_memory().unwrap();

    // Create 10 keys
    for i in 0..10 {
        db.json_set(
            &format!("k{}", i),
            "$",
            &format!(r#"{{"val":{}}}"#, i),
            false,
            false,
        ).unwrap();
    }

    let keys: Vec<String> = (0..10).map(|i| format!("k{}", i)).collect();
    let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();

    let results = db.json_mget(&key_refs, "$.val").unwrap();
    assert_eq!(results.len(), 10);

    for (i, result) in results.iter().enumerate() {
        assert_eq!(result.as_deref(), Some(i.to_string().as_str()));
    }
}

#[test]
fn test_json_mget_mixed_existing_missing() {
    let db = Db::open_memory().unwrap();

    db.json_set("exists1", "$", r#"{"a":1}"#, false, false).unwrap();
    db.json_set("exists2", "$", r#"{"a":2}"#, false, false).unwrap();

    let results = db.json_mget(&["exists1", "missing", "exists2"], "$.a").unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].as_deref(), Some("1"));
    assert!(results[1].is_none());
    assert_eq!(results[2].as_deref(), Some("2"));
}

// ============================================================
// Issue #12: JSON.FORGET alias
// ============================================================

#[test]
fn test_json_del_as_forget() {
    let db = Db::open_memory().unwrap();
    db.json_set("fk", "$", r#"{"a":1}"#, false, false).unwrap();

    // json_del is what JSON.FORGET dispatches to
    let count = db.json_del("fk", None).unwrap();
    assert_eq!(count, 1);

    let val = db.json_get("fk", &[]).unwrap();
    assert!(val.is_none());
}

// ============================================================
// Issue #11: json_set double SELECT on key miss
// ============================================================

#[test]
fn test_json_set_nested_path_new_key() {
    let db = Db::open_memory().unwrap();

    // Setting a nested path on a non-existent key should create it with empty obj base
    assert!(db.json_set("nk", "$.foo", r#""bar""#, false, false).unwrap());
    let val = db.json_get("nk", &["$.foo"]).unwrap().unwrap();
    assert_eq!(val, r#""bar""#);
}

// ============================================================
// Issue #10: Path navigation dedup (verify refactor didn't break nested paths)
// ============================================================

#[test]
fn test_navigate_nested_operations() {
    let db = Db::open_memory().unwrap();
    db.json_set("nav", "$", r#"{"a":{"b":{"num":5,"str":"hello","bool":true,"arr":[1,2,3],"obj":{"x":1}}}}"#, false, false).unwrap();

    // toggle nested bool
    let toggled = db.json_toggle("nav", "$.a.b.bool").unwrap();
    assert_eq!(toggled, vec![false]);

    // numincrby nested
    let val = db.json_numincrby("nav", "$.a.b.num", 10.0).unwrap();
    assert_eq!(val, "15");

    // strappend nested
    let len = db.json_strappend("nav", Some("$.a.b.str"), r#"" world""#).unwrap();
    assert_eq!(len, 11); // "hello world"

    // arrappend nested
    let new_len = db.json_arrappend("nav", "$.a.b.arr", &["4"]).unwrap();
    assert_eq!(new_len, 4);

    // clear nested obj
    let cleared = db.json_clear("nav", Some("$.a.b.obj")).unwrap();
    assert_eq!(cleared, 1);
    let val = db.json_get("nav", &["$.a.b.obj"]).unwrap().unwrap();
    assert_eq!(val, "{}");
}
