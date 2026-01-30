use crate::db::*;
use super::{cleanup_db, temp_db_path};
// --- Session 6: Hash operations tests ---

#[test]
fn test_hset_hget() {
    let db = Db::open_memory().unwrap();

    // HSET creates new fields
    let count = db
        .hset("myhash", &[("field1", b"value1".as_slice())])
        .unwrap();
    assert_eq!(count, 1);

    // HGET retrieves field
    let value = db.hget("myhash", "field1").unwrap();
    assert_eq!(value, Some(b"value1".to_vec()));

    // HGET non-existent field
    let value = db.hget("myhash", "nonexistent").unwrap();
    assert_eq!(value, None);

    // HGET non-existent key
    let value = db.hget("nonexistent", "field1").unwrap();
    assert_eq!(value, None);
}

#[test]
fn test_hset_multiple() {
    let db = Db::open_memory().unwrap();

    // Set multiple fields at once
    let count = db
        .hset(
            "myhash",
            &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")],
        )
        .unwrap();
    assert_eq!(count, 3);

    assert_eq!(db.hget("myhash", "f1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(db.hget("myhash", "f2").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(db.hget("myhash", "f3").unwrap(), Some(b"v3".to_vec()));
}

#[test]
fn test_hset_update() {
    let db = Db::open_memory().unwrap();

    // Set initial value
    let count1 = db
        .hset("myhash", &[("field", b"value1".as_slice())])
        .unwrap();
    assert_eq!(count1, 1);

    // Update existing field (returns 0 new fields)
    let count2 = db
        .hset("myhash", &[("field", b"value2".as_slice())])
        .unwrap();
    assert_eq!(count2, 0);

    assert_eq!(
        db.hget("myhash", "field").unwrap(),
        Some(b"value2".to_vec())
    );
}

#[test]
fn test_hmget() {
    let db = Db::open_memory().unwrap();

    db.hset("myhash", &[("f1", b"v1".as_slice()), ("f2", b"v2")])
        .unwrap();

    let values = db.hmget("myhash", &["f1", "f2", "f3"]).unwrap();
    assert_eq!(values.len(), 3);
    assert_eq!(values[0], Some(b"v1".to_vec()));
    assert_eq!(values[1], Some(b"v2".to_vec()));
    assert_eq!(values[2], None);
}

#[test]
fn test_hmget_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let values = db.hmget("nonexistent", &["f1", "f2"]).unwrap();
    assert_eq!(values.len(), 2);
    assert_eq!(values[0], None);
    assert_eq!(values[1], None);
}

#[test]
fn test_hgetall() {
    let db = Db::open_memory().unwrap();

    db.hset("myhash", &[("f1", b"v1".as_slice()), ("f2", b"v2")])
        .unwrap();

    let all = db.hgetall("myhash").unwrap();
    assert_eq!(all.len(), 2);

    // Convert to hashmap for easier checking
    let map: std::collections::HashMap<_, _> = all.into_iter().collect();
    assert_eq!(map.get("f1"), Some(&b"v1".to_vec()));
    assert_eq!(map.get("f2"), Some(&b"v2".to_vec()));
}

#[test]
fn test_hgetall_nonexistent() {
    let db = Db::open_memory().unwrap();

    let all = db.hgetall("nonexistent").unwrap();
    assert!(all.is_empty());
}

#[test]
fn test_hdel() {
    let db = Db::open_memory().unwrap();

    db.hset(
        "myhash",
        &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")],
    )
    .unwrap();

    // Delete one field
    let count = db.hdel("myhash", &["f1"]).unwrap();
    assert_eq!(count, 1);
    assert_eq!(db.hget("myhash", "f1").unwrap(), None);

    // Delete multiple fields (including non-existent)
    let count = db.hdel("myhash", &["f2", "f3", "f4"]).unwrap();
    assert_eq!(count, 2);
}

#[test]
fn test_hdel_removes_empty_key() {
    let db = Db::open_memory().unwrap();

    db.hset("myhash", &[("field", b"value".as_slice())])
        .unwrap();

    // Verify key exists
    assert_eq!(db.key_type("myhash").unwrap(), Some(KeyType::Hash));

    // Delete the only field
    db.hdel("myhash", &["field"]).unwrap();

    // Key should be removed
    assert_eq!(db.key_type("myhash").unwrap(), None);
}

#[test]
fn test_hdel_nonexistent() {
    let db = Db::open_memory().unwrap();

    let count = db.hdel("nonexistent", &["field"]).unwrap();
    assert_eq!(count, 0);
}

#[test]
fn test_hexists() {
    let db = Db::open_memory().unwrap();

    db.hset("myhash", &[("field", b"value".as_slice())])
        .unwrap();

    assert!(db.hexists("myhash", "field").unwrap());
    assert!(!db.hexists("myhash", "nonexistent").unwrap());
    assert!(!db.hexists("nonexistent", "field").unwrap());
}

#[test]
fn test_hkeys() {
    let db = Db::open_memory().unwrap();

    db.hset(
        "myhash",
        &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")],
    )
    .unwrap();

    let keys = db.hkeys("myhash").unwrap();
    assert_eq!(keys.len(), 3);
    assert!(keys.contains(&"f1".to_string()));
    assert!(keys.contains(&"f2".to_string()));
    assert!(keys.contains(&"f3".to_string()));
}

#[test]
fn test_hkeys_nonexistent() {
    let db = Db::open_memory().unwrap();

    let keys = db.hkeys("nonexistent").unwrap();
    assert!(keys.is_empty());
}

#[test]
fn test_hvals() {
    let db = Db::open_memory().unwrap();

    db.hset("myhash", &[("f1", b"v1".as_slice()), ("f2", b"v2")])
        .unwrap();

    let vals = db.hvals("myhash").unwrap();
    assert_eq!(vals.len(), 2);
    assert!(vals.contains(&b"v1".to_vec()));
    assert!(vals.contains(&b"v2".to_vec()));
}

#[test]
fn test_hvals_nonexistent() {
    let db = Db::open_memory().unwrap();

    let vals = db.hvals("nonexistent").unwrap();
    assert!(vals.is_empty());
}

#[test]
fn test_hlen() {
    let db = Db::open_memory().unwrap();

    assert_eq!(db.hlen("nonexistent").unwrap(), 0);

    db.hset("myhash", &[("f1", b"v1".as_slice())]).unwrap();
    assert_eq!(db.hlen("myhash").unwrap(), 1);

    db.hset("myhash", &[("f2", b"v2".as_slice()), ("f3", b"v3")])
        .unwrap();
    assert_eq!(db.hlen("myhash").unwrap(), 3);
}

#[test]
fn test_hincrby() {
    let db = Db::open_memory().unwrap();

    // HINCRBY on non-existent field starts at 0
    assert_eq!(db.hincrby("myhash", "counter", 5).unwrap(), 5);
    assert_eq!(db.hincrby("myhash", "counter", 10).unwrap(), 15);
    assert_eq!(db.hincrby("myhash", "counter", -3).unwrap(), 12);

    // HINCRBY on existing integer
    db.hset("myhash", &[("num", b"100".as_slice())]).unwrap();
    assert_eq!(db.hincrby("myhash", "num", 50).unwrap(), 150);
}

#[test]
fn test_hincrby_not_integer() {
    let db = Db::open_memory().unwrap();

    db.hset("myhash", &[("str", b"hello".as_slice())]).unwrap();
    assert!(db.hincrby("myhash", "str", 1).is_err());
}

#[test]
fn test_hincrbyfloat() {
    let db = Db::open_memory().unwrap();

    // Start from 0
    let result = db.hincrbyfloat("myhash", "float", 0.1).unwrap();
    assert!(result.starts_with("0.1"));

    // Increment existing
    db.hset("myhash", &[("pi", b"3.14".as_slice())]).unwrap();
    let result = db.hincrbyfloat("myhash", "pi", 0.01).unwrap();
    assert!(result.starts_with("3.15"));
}

#[test]
fn test_hincrbyfloat_not_float() {
    let db = Db::open_memory().unwrap();

    db.hset("myhash", &[("str", b"hello".as_slice())]).unwrap();
    assert!(db.hincrbyfloat("myhash", "str", 1.0).is_err());
}

#[test]
fn test_hsetnx() {
    let db = Db::open_memory().unwrap();

    // First HSETNX should succeed
    assert!(db.hsetnx("myhash", "field", b"value1").unwrap());
    assert_eq!(
        db.hget("myhash", "field").unwrap(),
        Some(b"value1".to_vec())
    );

    // Second HSETNX should fail
    assert!(!db.hsetnx("myhash", "field", b"value2").unwrap());
    assert_eq!(
        db.hget("myhash", "field").unwrap(),
        Some(b"value1".to_vec())
    );
}

#[test]
fn test_hash_type() {
    let db = Db::open_memory().unwrap();

    db.hset("myhash", &[("field", b"value".as_slice())])
        .unwrap();
    assert_eq!(db.key_type("myhash").unwrap(), Some(KeyType::Hash));
}

#[test]
fn test_hash_wrong_type() {
    let db = Db::open_memory().unwrap();

    // Create a string key
    db.set("mystring", b"value", None).unwrap();

    // Try hash operations on string key - should fail
    assert!(db
        .hset("mystring", &[("field", b"value".as_slice())])
        .is_err());
    assert!(db.hget("mystring", "field").is_err());
    assert!(db.hdel("mystring", &["field"]).is_err());
}

// --- Session 6: Disk tests for hash operations ---

#[test]
fn test_disk_hset_hget() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.hset("myhash", &[("f1", b"v1".as_slice()), ("f2", b"v2")])
        .unwrap();

    assert_eq!(db.hget("myhash", "f1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(db.hget("myhash", "f2").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(db.hget("myhash", "f3").unwrap(), None);

    cleanup_db(&path);
}

#[test]
fn test_disk_hmget_hgetall() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.hset(
        "myhash",
        &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")],
    )
    .unwrap();

    // HMGET
    let values = db.hmget("myhash", &["f1", "f3", "f4"]).unwrap();
    assert_eq!(values[0], Some(b"v1".to_vec()));
    assert_eq!(values[1], Some(b"v3".to_vec()));
    assert_eq!(values[2], None);

    // HGETALL
    let all = db.hgetall("myhash").unwrap();
    assert_eq!(all.len(), 3);

    cleanup_db(&path);
}

#[test]
fn test_disk_hdel_hexists() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.hset("myhash", &[("f1", b"v1".as_slice()), ("f2", b"v2")])
        .unwrap();

    assert!(db.hexists("myhash", "f1").unwrap());
    assert!(!db.hexists("myhash", "f3").unwrap());

    let count = db.hdel("myhash", &["f1", "f3"]).unwrap();
    assert_eq!(count, 1);

    assert!(!db.hexists("myhash", "f1").unwrap());

    cleanup_db(&path);
}

#[test]
fn test_disk_hkeys_hvals_hlen() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.hset("myhash", &[("f1", b"v1".as_slice()), ("f2", b"v2")])
        .unwrap();

    assert_eq!(db.hlen("myhash").unwrap(), 2);

    let keys = db.hkeys("myhash").unwrap();
    assert!(keys.contains(&"f1".to_string()));
    assert!(keys.contains(&"f2".to_string()));

    let vals = db.hvals("myhash").unwrap();
    assert!(vals.contains(&b"v1".to_vec()));
    assert!(vals.contains(&b"v2".to_vec()));

    cleanup_db(&path);
}

#[test]
fn test_disk_hincrby() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    assert_eq!(db.hincrby("myhash", "counter", 10).unwrap(), 10);
    assert_eq!(db.hincrby("myhash", "counter", 5).unwrap(), 15);
    assert_eq!(db.hincrby("myhash", "counter", -20).unwrap(), -5);

    cleanup_db(&path);
}

#[test]
fn test_disk_hincrbyfloat() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    let r1: f64 = db
        .hincrbyfloat("myhash", "float", 1.5)
        .unwrap()
        .parse()
        .unwrap();
    assert!((r1 - 1.5).abs() < 0.001);

    let r2: f64 = db
        .hincrbyfloat("myhash", "float", 0.5)
        .unwrap()
        .parse()
        .unwrap();
    assert!((r2 - 2.0).abs() < 0.001);

    cleanup_db(&path);
}

#[test]
fn test_disk_hsetnx() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    assert!(db.hsetnx("myhash", "field", b"value1").unwrap());
    assert!(!db.hsetnx("myhash", "field", b"value2").unwrap());
    assert_eq!(
        db.hget("myhash", "field").unwrap(),
        Some(b"value1".to_vec())
    );

    cleanup_db(&path);
}

// --- Phase 14.3: Redis compatibility regression tests ---

#[test]
fn test_hincrby_overflow_detection() {
    let db = Db::open_memory().unwrap();

    // Set field to near i64::MAX
    db.hset("hash", &[("counter", i64::MAX.to_string().as_bytes())]).unwrap();

    // Incrementing by 1 should overflow
    let result = db.hincrby("hash", "counter", 1);
    assert!(result.is_err(), "HINCRBY should fail on overflow");

    // Set field to near i64::MIN
    db.hset("hash", &[("counter", i64::MIN.to_string().as_bytes())]).unwrap();

    // Decrementing should overflow
    let result = db.hincrby("hash", "counter", -1);
    assert!(result.is_err(), "HINCRBY with negative should fail on underflow");
}

#[test]
fn test_hincrbyfloat_nan_infinity_rejection() {
    let db = Db::open_memory().unwrap();

    // Set field to large float
    db.hset("hash", &[("val", b"1.7976931348623157e+308")]).unwrap();

    // Adding f64::MAX should produce infinity
    let result = db.hincrbyfloat("hash", "val", f64::MAX);
    assert!(result.is_err(), "HINCRBYFLOAT should reject result producing Infinity");

    // NaN input
    let result = db.hincrbyfloat("hash", "val", f64::NAN);
    assert!(result.is_err(), "HINCRBYFLOAT should reject NaN input");

    // Infinity input
    let result = db.hincrbyfloat("hash", "val", f64::INFINITY);
    assert!(result.is_err(), "HINCRBYFLOAT should reject Infinity input");
}

#[test]
fn test_hset_duplicate_fields_overcount() {
    let db = Db::open_memory().unwrap();

    // HSET with duplicate field names - should count as 1 new field, not 2
    let count = db.hset("hash", &[("field", b"value1"), ("field", b"value2")]).unwrap();
    assert_eq!(count, 1, "HSET with duplicate fields should count unique new fields");

    // Value should be the last one
    let val = db.hget("hash", "field").unwrap().unwrap();
    assert_eq!(val, b"value2");

    // Now update with same duplicates - should be 0 new fields
    let count = db.hset("hash", &[("field", b"value3"), ("field", b"value4")]).unwrap();
    assert_eq!(count, 0, "HSET updating existing duplicate fields should return 0");
}

// ============================================================
// Regression tests for hash bug fixes
// ============================================================

/// Regression: hdel of some (not all) fields must bump key version.
/// Before the fix, version only incremented when all fields were deleted
/// (triggering key removal). Partial deletes left version stale, which
/// broke WATCH/UNWATCH optimistic locking.
#[test]
fn test_regression_hdel_partial_bumps_version() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")])
        .unwrap();

    let v0 = db.get_version("h").unwrap();

    // Delete one field (hash still has f2, f3)
    let deleted = db.hdel("h", &["f1"]).unwrap();
    assert_eq!(deleted, 1);

    let v1 = db.get_version("h").unwrap();
    assert!(v1 > v0, "hdel of partial fields must bump version (was {v0}, now {v1})");

    // Delete two more (hash empty → key removed → version goes to 0)
    db.hdel("h", &["f2", "f3"]).unwrap();
    let v2 = db.get_version("h").unwrap();
    assert_eq!(v2, 0, "version should be 0 after key is fully removed");
}

/// Regression: hdel of zero fields should NOT bump version.
#[test]
fn test_regression_hdel_no_match_no_version_bump() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice())]).unwrap();

    let v0 = db.get_version("h").unwrap();
    let deleted = db.hdel("h", &["nonexistent"]).unwrap();
    assert_eq!(deleted, 0);

    let v1 = db.get_version("h").unwrap();
    assert_eq!(v1, v0, "hdel that removes nothing should not bump version");
}

/// Regression: hgetdel must bump key version when fields are deleted.
/// Before the fix, hgetdel returned values and deleted rows but never
/// updated the key version, breaking optimistic locking.
#[test]
fn test_regression_hgetdel_bumps_version() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")])
        .unwrap();

    let v0 = db.get_version("h").unwrap();

    let results = db.hgetdel("h", &["f1", "f2"]).unwrap();
    assert_eq!(results[0], Some(b"v1".to_vec()));
    assert_eq!(results[1], Some(b"v2".to_vec()));

    let v1 = db.get_version("h").unwrap();
    assert!(v1 > v0, "hgetdel must bump version (was {v0}, now {v1})");
}

/// Regression: hgetdel of nonexistent fields should NOT bump version.
#[test]
fn test_regression_hgetdel_no_match_no_version_bump() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice())]).unwrap();

    let v0 = db.get_version("h").unwrap();
    let results = db.hgetdel("h", &["nonexistent"]).unwrap();
    assert_eq!(results[0], None);

    let v1 = db.get_version("h").unwrap();
    assert_eq!(v1, v0, "hgetdel that deletes nothing should not bump version");
}

/// Regression: hrandfield with negative count must return exactly
/// abs(count) results and may contain duplicates.
/// Before the fix, negative count issued N separate random queries,
/// which was both slow and could produce wrong results.
#[test]
fn test_regression_hrandfield_negative_count() {
    let db = Db::open_memory().unwrap();
    db.hset(
        "h",
        &[
            ("f1", b"v1".as_slice()),
            ("f2", b"v2"),
            ("f3", b"v3"),
        ],
    )
    .unwrap();

    // Negative count: ask for 10 from a 3-field hash
    // Must return exactly 10 results (with potential duplicates)
    let results = db.hrandfield("h", Some(-10), false).unwrap();
    assert_eq!(
        results.len(),
        10,
        "hrandfield with negative count must return exactly abs(count) items"
    );

    // All returned fields must be valid fields from the hash
    let valid_fields: std::collections::HashSet<&str> =
        ["f1", "f2", "f3"].iter().cloned().collect();
    for (field, _) in &results {
        assert!(
            valid_fields.contains(field.as_str()),
            "hrandfield returned unknown field: {field}"
        );
    }
}

/// Regression: hrandfield with negative count and WITHVALUES must
/// return field-value pairs for all results.
#[test]
fn test_regression_hrandfield_negative_count_with_values() {
    let db = Db::open_memory().unwrap();
    db.hset(
        "h",
        &[("f1", b"v1".as_slice()), ("f2", b"v2")],
    )
    .unwrap();

    let results = db.hrandfield("h", Some(-5), true).unwrap();
    assert_eq!(results.len(), 5);

    let expected: std::collections::HashMap<&str, &[u8]> =
        [("f1", b"v1".as_slice()), ("f2", b"v2")].into_iter().collect();

    for (field, value) in &results {
        let expected_val = expected.get(field.as_str()).expect("unknown field returned");
        assert_eq!(
            value.as_ref().expect("WITHVALUES must return Some"),
            &expected_val.to_vec(),
            "value mismatch for field {field}"
        );
    }
}

/// Regression: hgetdel batch correctness — multi-field get+delete
/// must return the correct value for each field, even when some
/// fields don't exist. Before the fix, per-field SELECT+DELETE could
/// have ordering issues.
#[test]
fn test_regression_hgetdel_multi_field_correctness() {
    let db = Db::open_memory().unwrap();
    db.hset(
        "h",
        &[
            ("a", b"alpha".as_slice()),
            ("b", b"bravo"),
            ("c", b"charlie"),
            ("d", b"delta"),
            ("e", b"echo"),
        ],
    )
    .unwrap();

    // Delete a mix of existing and non-existing fields
    let results = db.hgetdel("h", &["b", "z", "d", "a", "y"]).unwrap();
    assert_eq!(results.len(), 5);
    assert_eq!(results[0], Some(b"bravo".to_vec()));
    assert_eq!(results[1], None); // z doesn't exist
    assert_eq!(results[2], Some(b"delta".to_vec()));
    assert_eq!(results[3], Some(b"alpha".to_vec()));
    assert_eq!(results[4], None); // y doesn't exist

    // Deleted fields gone, remaining fields intact
    assert_eq!(db.hget("h", "a").unwrap(), None);
    assert_eq!(db.hget("h", "b").unwrap(), None);
    assert_eq!(db.hget("h", "c").unwrap(), Some(b"charlie".to_vec()));
    assert_eq!(db.hget("h", "d").unwrap(), None);
    assert_eq!(db.hget("h", "e").unwrap(), Some(b"echo".to_vec()));
}

/// Regression: hgetdel that removes all fields must clean up the key.
#[test]
fn test_regression_hgetdel_removes_last_fields_cleans_key() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")])
        .unwrap();

    let results = db.hgetdel("h", &["f1", "f2"]).unwrap();
    assert_eq!(results[0], Some(b"v1".to_vec()));
    assert_eq!(results[1], Some(b"v2".to_vec()));

    // Key should be fully removed
    assert_eq!(db.key_type("h").unwrap(), None);
    assert_eq!(db.get_version("h").unwrap(), 0);
}

// Note: cmd_hrandfield extra-args rejection (args.len() > 3) is validated
// at the command handler layer (server/commands/hashes.rs) and cannot be
// unit-tested from the db test module due to module visibility. The fix
// changed the guard from no upper bound to `args.len() > 3`.

