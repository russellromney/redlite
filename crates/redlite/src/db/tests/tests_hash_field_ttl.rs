use crate::db::*;

// Helper: set a hash field's expire_at directly via raw SQL for testing
fn set_field_expire(db: &Db, key: &str, field: &str, expire_at_ms: i64) {
    // Use hexpire_fields to set the TTL
    db.hexpire_fields(key, &[field], expire_at_ms, None).unwrap();
}

/// Get the current time in ms (same as Db::now_ms())
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

// ============================================================
// 1. hexpire_fields with various conditions (NX, XX, GT, LT)
// ============================================================

#[test]
fn test_hexpire_fields_basic() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let now = now_ms();
    let future = now + 60_000; // 60 seconds from now

    let results = db.hexpire_fields("h", &["f1", "f2", "f3"], future, None).unwrap();
    assert_eq!(results, vec![1, 1, -2]); // f1 set, f2 set, f3 doesn't exist
}

#[test]
fn test_hexpire_fields_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let results = db.hexpire_fields("nokey", &["f1", "f2"], now_ms() + 60_000, None).unwrap();
    assert_eq!(results, vec![-2, -2]);
}

#[test]
fn test_hexpire_fields_past_deletes() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let past = now_ms() - 1000;
    let results = db.hexpire_fields("h", &["f1"], past, None).unwrap();
    assert_eq!(results, vec![2]); // deleted because in the past

    // f1 should be gone
    assert_eq!(db.hget("h", "f1").unwrap(), None);
    // f2 still there
    assert_eq!(db.hget("h", "f2").unwrap(), Some(b"v2".to_vec()));
}

#[test]
fn test_hexpire_fields_condition_nx() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let now = now_ms();
    let future1 = now + 60_000;
    let future2 = now + 120_000;

    // Set TTL on f1 only
    db.hexpire_fields("h", &["f1"], future1, None).unwrap();

    // NX: only set if no TTL
    let results = db.hexpire_fields("h", &["f1", "f2"], future2, Some("NX")).unwrap();
    assert_eq!(results[0], 0); // f1 already has TTL, condition not met
    assert_eq!(results[1], 1); // f2 has no TTL, set successfully
}

#[test]
fn test_hexpire_fields_condition_xx() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let now = now_ms();
    let future1 = now + 60_000;
    let future2 = now + 120_000;

    // Set TTL on f1 only
    db.hexpire_fields("h", &["f1"], future1, None).unwrap();

    // XX: only set if has TTL
    let results = db.hexpire_fields("h", &["f1", "f2"], future2, Some("XX")).unwrap();
    assert_eq!(results[0], 1); // f1 has TTL, updated
    assert_eq!(results[1], 0); // f2 has no TTL, condition not met
}

#[test]
fn test_hexpire_fields_condition_gt() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let now = now_ms();
    let future1 = now + 60_000;
    let future_less = now + 30_000;
    let future_more = now + 120_000;

    // Set TTL on f1
    db.hexpire_fields("h", &["f1"], future1, None).unwrap();

    // GT with smaller value: should not set
    let results = db.hexpire_fields("h", &["f1"], future_less, Some("GT")).unwrap();
    assert_eq!(results[0], 0);

    // GT with larger value: should set
    let results = db.hexpire_fields("h", &["f1"], future_more, Some("GT")).unwrap();
    assert_eq!(results[0], 1);

    // GT on field with no TTL: should NOT set (no TTL = persistent/infinite, already greater)
    let results = db.hexpire_fields("h", &["f2"], future1, Some("GT")).unwrap();
    assert_eq!(results[0], 0);
}

#[test]
fn test_hexpire_fields_condition_lt() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let now = now_ms();
    let future1 = now + 60_000;
    let future_less = now + 30_000;
    let future_more = now + 120_000;

    // Set TTL on f1
    db.hexpire_fields("h", &["f1"], future1, None).unwrap();

    // LT with larger value: should not set
    let results = db.hexpire_fields("h", &["f1"], future_more, Some("LT")).unwrap();
    assert_eq!(results[0], 0);

    // LT with smaller value: should set
    let results = db.hexpire_fields("h", &["f1"], future_less, Some("LT")).unwrap();
    assert_eq!(results[0], 1);

    // LT on field with no TTL: SHOULD set (finite TTL is less than persistent/infinite)
    let results = db.hexpire_fields("h", &["f2"], future1, Some("LT")).unwrap();
    assert_eq!(results[0], 1);
}

// ============================================================
// 2. Read paths filter expired fields
// ============================================================

#[test]
fn test_hget_filters_expired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    // Expire f1 in the past
    let past = now_ms() - 1000;
    set_field_expire(&db, "h", "f1", past);

    assert_eq!(db.hget("h", "f1").unwrap(), None);
    assert_eq!(db.hget("h", "f2").unwrap(), Some(b"v2".to_vec()));
}

#[test]
fn test_hgetall_filters_expired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")]).unwrap();

    // Expire f1 in the past
    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    let all = db.hgetall("h").unwrap();
    assert_eq!(all.len(), 2);
    let map: std::collections::HashMap<_, _> = all.into_iter().collect();
    assert_eq!(map.get("f2"), Some(&b"v2".to_vec()));
    assert_eq!(map.get("f3"), Some(&b"v3".to_vec()));
    assert!(!map.contains_key("f1"));
}

#[test]
fn test_hlen_filters_expired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")]).unwrap();

    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    assert_eq!(db.hlen("h").unwrap(), 2);
}

#[test]
fn test_hexists_filters_expired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice())]).unwrap();

    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    assert!(!db.hexists("h", "f1").unwrap());
}

#[test]
fn test_hkeys_filters_expired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    let keys = db.hkeys("h").unwrap();
    assert_eq!(keys, vec!["f2".to_string()]);
}

#[test]
fn test_hvals_filters_expired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    let vals = db.hvals("h").unwrap();
    assert_eq!(vals, vec![b"v2".to_vec()]);
}

#[test]
fn test_hstrlen_filters_expired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"hello".as_slice())]).unwrap();

    assert_eq!(db.hstrlen("h", "f1").unwrap(), 5);

    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    assert_eq!(db.hstrlen("h", "f1").unwrap(), 0);
}

#[test]
fn test_hmget_filters_expired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")]).unwrap();

    set_field_expire(&db, "h", "f2", now_ms() - 1000);

    let values = db.hmget("h", &["f1", "f2", "f3"]).unwrap();
    assert_eq!(values[0], Some(b"v1".to_vec()));
    assert_eq!(values[1], None); // expired
    assert_eq!(values[2], Some(b"v3".to_vec()));
}

#[test]
fn test_hrandfield_filters_expired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    // Expire f1
    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    // Request 10 random fields - should only ever get f2
    for _ in 0..20 {
        let results = db.hrandfield("h", Some(10), true).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, "f2");
        assert_eq!(results[0].1, Some(b"v2".to_vec()));
    }
}

#[test]
fn test_hscan_filters_expired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")]).unwrap();

    set_field_expire(&db, "h", "f2", now_ms() - 1000);

    let (cursor, fields) = db.hscan("h", "0", None, 100).unwrap();
    assert_eq!(cursor, "0"); // all consumed
    assert_eq!(fields.len(), 2);

    let field_names: Vec<&str> = fields.iter().map(|(f, _)| f.as_str()).collect();
    assert!(field_names.contains(&"f1"));
    assert!(field_names.contains(&"f3"));
    assert!(!field_names.contains(&"f2"));
}

// ============================================================
// 3. hincrby/hincrbyfloat treat expired field as 0
// ============================================================

#[test]
fn test_hincrby_expired_field_starts_from_zero() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("counter", b"100".as_slice())]).unwrap();

    // Expire the field
    set_field_expire(&db, "h", "counter", now_ms() - 1000);

    // hincrby on expired field should start from 0
    let result = db.hincrby("h", "counter", 5).unwrap();
    assert_eq!(result, 5);
}

#[test]
fn test_hincrbyfloat_expired_field_starts_from_zero() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("val", b"3.14".as_slice())]).unwrap();

    // Expire the field
    set_field_expire(&db, "h", "val", now_ms() - 1000);

    // hincrbyfloat on expired field should start from 0.0
    let result: f64 = db.hincrbyfloat("h", "val", 1.5).unwrap().parse().unwrap();
    assert!((result - 1.5).abs() < 0.001);
}

#[test]
fn test_hincrby_clears_ttl() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("counter", b"10".as_slice())]).unwrap();

    // Set TTL on counter
    let future = now_ms() + 60_000;
    db.hexpire_fields("h", &["counter"], future, None).unwrap();

    // hincrby should clear the TTL
    db.hincrby("h", "counter", 5).unwrap();

    let ttl = db.hpttl_fields("h", &["counter"]).unwrap();
    assert_eq!(ttl[0], -1); // no TTL
}

// ============================================================
// 4. hsetnx allows overwriting expired field
// ============================================================

#[test]
fn test_hsetnx_overwrites_expired_field() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"old".as_slice())]).unwrap();

    // Expire f1
    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    // hsetnx should succeed because field is expired (treated as non-existent)
    let result = db.hsetnx("h", "f1", b"new").unwrap();
    assert!(result);

    assert_eq!(db.hget("h", "f1").unwrap(), Some(b"new".to_vec()));
}

#[test]
fn test_hsetnx_does_not_overwrite_non_expired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"existing".as_slice())]).unwrap();

    // Set future TTL
    db.hexpire_fields("h", &["f1"], now_ms() + 60_000, None).unwrap();

    // hsetnx should fail because field is still valid
    let result = db.hsetnx("h", "f1", b"new").unwrap();
    assert!(!result);

    assert_eq!(db.hget("h", "f1").unwrap(), Some(b"existing".to_vec()));
}

// ============================================================
// 5. hset clears field TTL on overwrite
// ============================================================

#[test]
fn test_hset_clears_field_ttl() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice())]).unwrap();

    // Set TTL on f1
    let future = now_ms() + 60_000;
    db.hexpire_fields("h", &["f1"], future, None).unwrap();

    // Verify TTL is set
    let ttl = db.hpttl_fields("h", &["f1"]).unwrap();
    assert!(ttl[0] > 0);

    // Overwrite with hset
    db.hset("h", &[("f1", b"v2".as_slice())]).unwrap();

    // TTL should be cleared
    let ttl = db.hpttl_fields("h", &["f1"]).unwrap();
    assert_eq!(ttl[0], -1);

    // Value should be updated
    assert_eq!(db.hget("h", "f1").unwrap(), Some(b"v2".to_vec()));
}

#[test]
fn test_hset_counts_expired_as_new() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    // Expire f1
    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    // hset f1 again - should count as new field since it's expired
    let count = db.hset("h", &[("f1", b"v1_new".as_slice())]).unwrap();
    assert_eq!(count, 1); // expired field treated as new
}

// ============================================================
// 6. httl_fields, hpttl_fields, hexpiretime_fields, hpexpiretime_fields
// ============================================================

#[test]
fn test_httl_fields() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let now = now_ms();
    let future = now + 30_000; // 30 seconds

    db.hexpire_fields("h", &["f1"], future, None).unwrap();

    let results = db.httl_fields("h", &["f1", "f2", "f3"]).unwrap();
    // f1 should have ~30 seconds TTL
    assert!(results[0] > 0 && results[0] <= 31);
    // f2 has no TTL
    assert_eq!(results[1], -1);
    // f3 doesn't exist
    assert_eq!(results[2], -2);
}

#[test]
fn test_httl_fields_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let results = db.httl_fields("nokey", &["f1"]).unwrap();
    assert_eq!(results, vec![-2]);
}

#[test]
fn test_hpttl_fields() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let now = now_ms();
    let future = now + 30_000;

    db.hexpire_fields("h", &["f1"], future, None).unwrap();

    let results = db.hpttl_fields("h", &["f1", "f2", "f3"]).unwrap();
    // f1 should have ~30000 ms TTL
    assert!(results[0] > 28_000 && results[0] <= 30_000);
    // f2 has no TTL
    assert_eq!(results[1], -1);
    // f3 doesn't exist
    assert_eq!(results[2], -2);
}

#[test]
fn test_hexpiretime_fields() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let now = now_ms();
    let future = now + 30_000;

    db.hexpire_fields("h", &["f1"], future, None).unwrap();

    let results = db.hexpiretime_fields("h", &["f1", "f2", "f3"]).unwrap();
    // f1 should have the unix timestamp in seconds
    assert_eq!(results[0], future / 1000);
    // f2 has no TTL
    assert_eq!(results[1], -1);
    // f3 doesn't exist
    assert_eq!(results[2], -2);
}

#[test]
fn test_hpexpiretime_fields() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let now = now_ms();
    let future = now + 30_000;

    db.hexpire_fields("h", &["f1"], future, None).unwrap();

    let results = db.hpexpiretime_fields("h", &["f1", "f2", "f3"]).unwrap();
    // f1 should have the unix timestamp in milliseconds
    assert_eq!(results[0], future);
    // f2 has no TTL
    assert_eq!(results[1], -1);
    // f3 doesn't exist
    assert_eq!(results[2], -2);
}

// ============================================================
// 7. hpersist_fields
// ============================================================

#[test]
fn test_hpersist_fields_removes_ttl() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let future = now_ms() + 60_000;
    db.hexpire_fields("h", &["f1"], future, None).unwrap();

    let results = db.hpersist_fields("h", &["f1", "f2", "f3"]).unwrap();
    assert_eq!(results[0], 1);  // removed TTL
    assert_eq!(results[1], -1); // no TTL to remove
    assert_eq!(results[2], -2); // field doesn't exist

    // Verify f1 now has no TTL
    let ttl = db.hpttl_fields("h", &["f1"]).unwrap();
    assert_eq!(ttl[0], -1);
}

#[test]
fn test_hpersist_fields_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let results = db.hpersist_fields("nokey", &["f1"]).unwrap();
    assert_eq!(results, vec![-2]);
}

// ============================================================
// 8. hgetdel
// ============================================================

#[test]
fn test_hgetdel_basic() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")]).unwrap();

    let results = db.hgetdel("h", &["f1", "f2", "f4"]).unwrap();
    assert_eq!(results[0], Some(b"v1".to_vec()));
    assert_eq!(results[1], Some(b"v2".to_vec()));
    assert_eq!(results[2], None); // f4 doesn't exist

    // f1 and f2 should be deleted
    assert_eq!(db.hget("h", "f1").unwrap(), None);
    assert_eq!(db.hget("h", "f2").unwrap(), None);
    // f3 still there
    assert_eq!(db.hget("h", "f3").unwrap(), Some(b"v3".to_vec()));
}

#[test]
fn test_hgetdel_expired_field() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    // Expire f1
    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    let results = db.hgetdel("h", &["f1", "f2"]).unwrap();
    assert_eq!(results[0], None); // expired, treated as non-existent
    assert_eq!(results[1], Some(b"v2".to_vec()));
}

#[test]
fn test_hgetdel_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let results = db.hgetdel("nokey", &["f1"]).unwrap();
    assert_eq!(results, vec![None]);
}

#[test]
fn test_hgetdel_removes_empty_key() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice())]).unwrap();

    let results = db.hgetdel("h", &["f1"]).unwrap();
    assert_eq!(results[0], Some(b"v1".to_vec()));

    // Key should be removed since hash is empty
    assert_eq!(db.hlen("h").unwrap(), 0);
}

// ============================================================
// 9. hgetex
// ============================================================

#[test]
fn test_hgetex_no_ttl_change() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let results = db.hgetex("h", &["f1", "f2", "f3"], None).unwrap();
    assert_eq!(results[0], Some(b"v1".to_vec()));
    assert_eq!(results[1], Some(b"v2".to_vec()));
    assert_eq!(results[2], None);
}

#[test]
fn test_hgetex_set_ttl() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let future = now_ms() + 30_000;
    let results = db.hgetex("h", &["f1", "f2"], Some(future)).unwrap();
    assert_eq!(results[0], Some(b"v1".to_vec()));
    assert_eq!(results[1], Some(b"v2".to_vec()));

    // Both should now have TTL
    let ttl = db.hpttl_fields("h", &["f1", "f2"]).unwrap();
    assert!(ttl[0] > 0);
    assert!(ttl[1] > 0);
}

#[test]
fn test_hgetex_persist() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice())]).unwrap();

    // Set TTL
    let future = now_ms() + 60_000;
    db.hexpire_fields("h", &["f1"], future, None).unwrap();

    // PERSIST (expire_at_ms = 0)
    let results = db.hgetex("h", &["f1"], Some(0)).unwrap();
    assert_eq!(results[0], Some(b"v1".to_vec()));

    // TTL should be removed
    let ttl = db.hpttl_fields("h", &["f1"]).unwrap();
    assert_eq!(ttl[0], -1);
}

#[test]
fn test_hgetex_expired_field() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice())]).unwrap();

    // Expire f1
    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    let results = db.hgetex("h", &["f1"], None).unwrap();
    assert_eq!(results[0], None);
}

#[test]
fn test_hgetex_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let results = db.hgetex("nokey", &["f1"], None).unwrap();
    assert_eq!(results, vec![None]);
}

#[test]
fn test_hgetex_past_expire_deletes() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    let past = now_ms() - 1000;
    let results = db.hgetex("h", &["f1"], Some(past)).unwrap();
    // Should still return the value
    assert_eq!(results[0], Some(b"v1".to_vec()));

    // But field should be deleted after
    assert_eq!(db.hget("h", "f1").unwrap(), None);
    // f2 still there
    assert_eq!(db.hget("h", "f2").unwrap(), Some(b"v2".to_vec()));
}

// ============================================================
// 10. hsetex
// ============================================================

#[test]
fn test_hsetex_basic() {
    let db = Db::open_memory().unwrap();

    let future = now_ms() + 30_000;
    let count = db.hsetex("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")], future).unwrap();
    assert_eq!(count, 2);

    // Values should be readable
    assert_eq!(db.hget("h", "f1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(db.hget("h", "f2").unwrap(), Some(b"v2".to_vec()));

    // Both should have TTL
    let ttl = db.hpttl_fields("h", &["f1", "f2"]).unwrap();
    assert!(ttl[0] > 0);
    assert!(ttl[1] > 0);
}

#[test]
fn test_hsetex_update_existing() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"old".as_slice())]).unwrap();

    let future = now_ms() + 30_000;
    let count = db.hsetex("h", &[("f1", b"new".as_slice()), ("f2", b"v2")], future).unwrap();
    assert_eq!(count, 1); // only f2 is new

    assert_eq!(db.hget("h", "f1").unwrap(), Some(b"new".to_vec()));
    assert_eq!(db.hget("h", "f2").unwrap(), Some(b"v2".to_vec()));
}

#[test]
fn test_hsetex_empty() {
    let db = Db::open_memory().unwrap();

    let count = db.hsetex("h", &[], now_ms() + 30_000).unwrap();
    assert_eq!(count, 0);
}

#[test]
fn test_hsetex_past_expire() {
    let db = Db::open_memory().unwrap();

    let past = now_ms() - 1000;
    let count = db.hsetex("h", &[("f1", b"v1".as_slice())], past).unwrap();
    assert_eq!(count, 1); // field was inserted

    // Field should be immediately expired (not readable)
    assert_eq!(db.hget("h", "f1").unwrap(), None);
}

// ============================================================
// 11. hdel counts only non-expired fields for empty hash cleanup
// ============================================================

#[test]
fn test_hdel_empty_hash_cleanup_with_expired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    // Expire f1
    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    // Delete f2 - only non-expired field
    db.hdel("h", &["f2"]).unwrap();

    // Hash should be cleaned up (no non-expired fields remain)
    assert_eq!(db.hlen("h").unwrap(), 0);
}

#[test]
fn test_hdel_does_not_cleanup_with_remaining_nonexpired() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")]).unwrap();

    // Expire f1
    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    // Delete f2 - f3 is still alive
    db.hdel("h", &["f2"]).unwrap();

    // Hash should still exist with f3
    assert_eq!(db.hlen("h").unwrap(), 1);
    assert_eq!(db.hget("h", "f3").unwrap(), Some(b"v3".to_vec()));
}

// ============================================================
// Additional edge cases
// ============================================================

#[test]
fn test_field_ttl_future_is_readable() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice())]).unwrap();

    // Set TTL far in the future
    let future = now_ms() + 3_600_000; // 1 hour
    db.hexpire_fields("h", &["f1"], future, None).unwrap();

    // Field should still be readable
    assert_eq!(db.hget("h", "f1").unwrap(), Some(b"v1".to_vec()));
    assert!(db.hexists("h", "f1").unwrap());
    assert_eq!(db.hlen("h").unwrap(), 1);
}

#[test]
fn test_hexpire_all_fields_cleanup_key() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice())]).unwrap();

    // Expire the only field in the past
    let past = now_ms() - 1000;
    let results = db.hexpire_fields("h", &["f1"], past, None).unwrap();
    assert_eq!(results[0], 2); // deleted

    // Key should be cleaned up
    assert_eq!(db.hlen("h").unwrap(), 0);
}

#[test]
fn test_hgetdel_and_hgetex_interplay() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice()), ("f2", b"v2"), ("f3", b"v3")]).unwrap();

    // Set TTL on f1
    let future = now_ms() + 60_000;
    db.hexpire_fields("h", &["f1"], future, None).unwrap();

    // hgetex with persist on f1
    let results = db.hgetex("h", &["f1"], Some(0)).unwrap();
    assert_eq!(results[0], Some(b"v1".to_vec()));

    // f1 should now have no TTL
    let ttl = db.hpttl_fields("h", &["f1"]).unwrap();
    assert_eq!(ttl[0], -1);

    // hgetdel f2
    let results = db.hgetdel("h", &["f2"]).unwrap();
    assert_eq!(results[0], Some(b"v2".to_vec()));

    // f2 gone, f1 and f3 remain
    assert_eq!(db.hlen("h").unwrap(), 2);
}

#[test]
fn test_hsetnx_clears_ttl_on_expired_overwrite() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("f1", b"v1".as_slice())]).unwrap();

    // Set TTL in past (expired)
    set_field_expire(&db, "h", "f1", now_ms() - 1000);

    // hsetnx overwrites expired field
    db.hsetnx("h", "f1", b"new").unwrap();

    // Should have no TTL now
    let ttl = db.hpttl_fields("h", &["f1"]).unwrap();
    assert_eq!(ttl[0], -1);
}

#[test]
fn test_hincrbyfloat_clears_ttl() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("val", b"10.5".as_slice())]).unwrap();

    // Set TTL
    let future = now_ms() + 60_000;
    db.hexpire_fields("h", &["val"], future, None).unwrap();

    // hincrbyfloat should clear the TTL
    db.hincrbyfloat("h", "val", 1.0).unwrap();

    let ttl = db.hpttl_fields("h", &["val"]).unwrap();
    assert_eq!(ttl[0], -1);
}

// ============================================================
// Regression tests for hash field TTL bug fixes
// ============================================================

/// Regression: TTL batch query functions must return correct per-field
/// results when querying multiple fields with mixed TTL states in a
/// single call. Before the fix, each field was queried individually
/// with separate SQL statements.
#[test]
fn test_regression_httl_batch_mixed_states() {
    let db = Db::open_memory().unwrap();
    db.hset(
        "h",
        &[
            ("has_ttl", b"v1".as_slice()),
            ("no_ttl", b"v2"),
            ("also_ttl", b"v3"),
        ],
    )
    .unwrap();

    let now = now_ms();
    let future1 = now + 30_000; // 30s
    let future2 = now + 120_000; // 120s

    db.hexpire_fields("h", &["has_ttl"], future1, None).unwrap();
    db.hexpire_fields("h", &["also_ttl"], future2, None).unwrap();

    // Query all 3 fields + 1 nonexistent in a single batch call
    let results = db.httl_fields("h", &["has_ttl", "no_ttl", "also_ttl", "missing"]).unwrap();
    assert_eq!(results.len(), 4);
    assert!(results[0] > 0 && results[0] <= 31, "has_ttl should have ~30s TTL, got {}", results[0]);
    assert_eq!(results[1], -1, "no_ttl should return -1");
    assert!(results[2] > 0 && results[2] <= 121, "also_ttl should have ~120s TTL, got {}", results[2]);
    assert_eq!(results[3], -2, "missing field should return -2");
}

/// Regression: hpttl_fields batch must return millisecond-precision
/// TTLs for all queried fields.
#[test]
fn test_regression_hpttl_batch_mixed_states() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("a", b"v1".as_slice()), ("b", b"v2")]).unwrap();

    let now = now_ms();
    let future = now + 60_000;
    db.hexpire_fields("h", &["a"], future, None).unwrap();

    let results = db.hpttl_fields("h", &["a", "b", "nonexistent"]).unwrap();
    assert_eq!(results.len(), 3);
    assert!(results[0] > 58_000 && results[0] <= 60_000, "field a should have ~60000ms TTL");
    assert_eq!(results[1], -1);
    assert_eq!(results[2], -2);
}

/// Regression: hexpiretime_fields batch must return correct unix
/// timestamps in seconds for all queried fields.
#[test]
fn test_regression_hexpiretime_batch_mixed_states() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("a", b"v1".as_slice()), ("b", b"v2")]).unwrap();

    let now = now_ms();
    let future = now + 60_000;
    db.hexpire_fields("h", &["a"], future, None).unwrap();

    let results = db.hexpiretime_fields("h", &["a", "b", "nonexistent"]).unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0], future / 1000, "field a expiretime should be unix seconds");
    assert_eq!(results[1], -1);
    assert_eq!(results[2], -2);
}

/// Regression: hpexpiretime_fields batch must return correct unix
/// timestamps in milliseconds for all queried fields.
#[test]
fn test_regression_hpexpiretime_batch_mixed_states() {
    let db = Db::open_memory().unwrap();
    db.hset("h", &[("a", b"v1".as_slice()), ("b", b"v2")]).unwrap();

    let now = now_ms();
    let future = now + 60_000;
    db.hexpire_fields("h", &["a"], future, None).unwrap();

    let results = db.hpexpiretime_fields("h", &["a", "b", "nonexistent"]).unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0], future, "field a pexpiretime should be unix milliseconds");
    assert_eq!(results[1], -1);
    assert_eq!(results[2], -2);
}

/// Regression: hpersist_fields must batch-persist multiple fields in a
/// single operation. Before the fix, each field was queried and updated
/// individually.
#[test]
fn test_regression_hpersist_batch_multiple_fields() {
    let db = Db::open_memory().unwrap();
    db.hset(
        "h",
        &[
            ("f1", b"v1".as_slice()),
            ("f2", b"v2"),
            ("f3", b"v3"),
            ("f4", b"v4"),
        ],
    )
    .unwrap();

    let now = now_ms();
    // Set TTL on f1, f2, f3 (f4 has no TTL)
    db.hexpire_fields("h", &["f1"], now + 30_000, None).unwrap();
    db.hexpire_fields("h", &["f2"], now + 60_000, None).unwrap();
    db.hexpire_fields("h", &["f3"], now + 90_000, None).unwrap();

    // Persist all 4 + 1 nonexistent in a single batch call
    let results = db.hpersist_fields("h", &["f1", "f2", "f3", "f4", "missing"]).unwrap();
    assert_eq!(results.len(), 5);
    assert_eq!(results[0], 1, "f1 had TTL, should be persisted");
    assert_eq!(results[1], 1, "f2 had TTL, should be persisted");
    assert_eq!(results[2], 1, "f3 had TTL, should be persisted");
    assert_eq!(results[3], -1, "f4 had no TTL");
    assert_eq!(results[4], -2, "missing field doesn't exist");

    // Verify all TTLs are actually cleared
    let ttls = db.hpttl_fields("h", &["f1", "f2", "f3", "f4"]).unwrap();
    assert_eq!(ttls, vec![-1, -1, -1, -1], "all fields should now have no TTL");
}

/// Regression: hpersist_fields on nonexistent key must return -2 for
/// all fields.
#[test]
fn test_regression_hpersist_batch_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let results = db.hpersist_fields("nokey", &["f1", "f2", "f3"]).unwrap();
    assert_eq!(results, vec![-2, -2, -2]);
}
