use crate::db::*;
use crate::types::ExpireCondition;
// --- Session 2: Key commands tests ---

#[test]
fn test_key_type() {
    let db = Db::open_memory().unwrap();

    // Non-existent key
    assert!(db.key_type("nonexistent").unwrap().is_none());

    // String type
    db.set("key", b"value", None).unwrap();
    assert_eq!(db.key_type("key").unwrap(), Some(KeyType::String));
}

#[test]
fn test_key_type_expired() {
    let db = Db::open_memory().unwrap();

    db.set("key", b"value", Some(Duration::from_millis(50)))
        .unwrap();
    assert_eq!(db.key_type("key").unwrap(), Some(KeyType::String));

    std::thread::sleep(Duration::from_millis(100));
    assert!(db.key_type("key").unwrap().is_none());
}

#[test]
fn test_ttl() {
    let db = Db::open_memory().unwrap();

    // Non-existent key
    assert_eq!(db.ttl("nonexistent").unwrap(), -2);

    // Key with no expiry
    db.set("key", b"value", None).unwrap();
    assert_eq!(db.ttl("key").unwrap(), -1);

    // Key with expiry
    db.set("expiring", b"value", Some(Duration::from_secs(10)))
        .unwrap();
    let ttl = db.ttl("expiring").unwrap();
    assert!(ttl >= 9 && ttl <= 10);
}

#[test]
fn test_pttl() {
    let db = Db::open_memory().unwrap();

    // Non-existent key
    assert_eq!(db.pttl("nonexistent").unwrap(), -2);

    // Key with no expiry
    db.set("key", b"value", None).unwrap();
    assert_eq!(db.pttl("key").unwrap(), -1);

    // Key with expiry
    db.set("expiring", b"value", Some(Duration::from_secs(10)))
        .unwrap();
    let pttl = db.pttl("expiring").unwrap();
    assert!(pttl >= 9900 && pttl <= 10000);
}

#[test]
fn test_exists() {
    let db = Db::open_memory().unwrap();

    // Non-existent key
    assert_eq!(db.exists(&["nonexistent"]).unwrap(), 0);

    db.set("k1", b"v1", None).unwrap();
    db.set("k2", b"v2", None).unwrap();

    assert_eq!(db.exists(&["k1"]).unwrap(), 1);
    assert_eq!(db.exists(&["k1", "k2"]).unwrap(), 2);
    assert_eq!(db.exists(&["k1", "k2", "k3"]).unwrap(), 2);
    // Duplicates count separately
    assert_eq!(db.exists(&["k1", "k1"]).unwrap(), 2);
}

#[test]
fn test_exists_expired() {
    let db = Db::open_memory().unwrap();

    db.set("key", b"value", Some(Duration::from_millis(50)))
        .unwrap();
    assert_eq!(db.exists(&["key"]).unwrap(), 1);

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(db.exists(&["key"]).unwrap(), 0);
}

#[test]
fn test_expire() {
    let db = Db::open_memory().unwrap();

    // Non-existent key
    assert!(!db.expire("nonexistent", 10).unwrap());

    // Existing key
    db.set("key", b"value", None).unwrap();
    assert!(db.expire("key", 1).unwrap());

    // Verify expiration works
    std::thread::sleep(Duration::from_millis(1100));
    assert!(db.get("key").unwrap().is_none());
}

#[test]
fn test_expire_negative() {
    let db = Db::open_memory().unwrap();

    db.set("key", b"value", None).unwrap();
    assert!(db.expire("key", -1).unwrap());
    // Key should be immediately expired
    assert!(db.get("key").unwrap().is_none());
}

#[test]
fn test_keys() {
    let db = Db::open_memory().unwrap();

    db.set("foo", b"1", None).unwrap();
    db.set("foobar", b"2", None).unwrap();
    db.set("bar", b"3", None).unwrap();

    let all = db.keys("*").unwrap();
    assert_eq!(all.len(), 3);

    let foo_keys = db.keys("foo*").unwrap();
    assert_eq!(foo_keys.len(), 2);
    assert!(foo_keys.contains(&"foo".to_string()));
    assert!(foo_keys.contains(&"foobar".to_string()));

    let bar_keys = db.keys("*bar").unwrap();
    assert_eq!(bar_keys.len(), 2);
    assert!(bar_keys.contains(&"bar".to_string()));
    assert!(bar_keys.contains(&"foobar".to_string()));
}

#[test]
fn test_keys_expired() {
    let db = Db::open_memory().unwrap();

    db.set("key", b"value", Some(Duration::from_millis(50)))
        .unwrap();

    assert_eq!(db.keys("*").unwrap().len(), 1);
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(db.keys("*").unwrap().len(), 0);
}

#[test]
fn test_scan_basic() {
    let db = Db::open_memory().unwrap();

    for i in 0..25 {
        db.set(&format!("key{:02}", i), b"value", None).unwrap();
    }

    // First scan - keyset pagination uses string cursors
    let (cursor, keys) = db.scan("0", None, 10, None).unwrap();
    assert_eq!(keys.len(), 10);
    assert_ne!(cursor, "0"); // Not done yet

    // Continue scanning
    let (cursor2, keys2) = db.scan(&cursor, None, 10, None).unwrap();
    assert_eq!(keys2.len(), 10);

    // Final scan
    let (cursor3, keys3) = db.scan(&cursor2, None, 10, None).unwrap();
    assert_eq!(keys3.len(), 5);
    assert_eq!(cursor3, "0"); // Done
}

#[test]
fn test_scan_match() {
    let db = Db::open_memory().unwrap();

    db.set("user:1", b"v", None).unwrap();
    db.set("user:2", b"v", None).unwrap();
    db.set("other:1", b"v", None).unwrap();

    let (_, keys) = db.scan("0", Some("user:*"), 100, None).unwrap();
    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&"user:1".to_string()));
    assert!(keys.contains(&"user:2".to_string()));
}

#[test]
fn test_scan_empty() {
    let db = Db::open_memory().unwrap();

    let (cursor, keys) = db.scan("0", None, 10, None).unwrap();
    assert_eq!(cursor, "0");
    assert!(keys.is_empty());
}

// --- Regression tests for keys audit fixes ---

#[test]
fn test_expire_bumps_version() {
    // Regression: expire() was missing version = version + 1
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    let v1 = db.get_version("key").unwrap();
    db.expire("key", 60).unwrap();
    let v2 = db.get_version("key").unwrap();
    assert!(v2 > v1, "EXPIRE should bump version for WATCH support");
}

#[test]
fn test_rename_basic() {
    let db = Db::open_memory().unwrap();
    db.set("old", b"value", None).unwrap();
    db.rename("old", "new").unwrap();

    assert!(db.get("old").unwrap().is_none());
    assert_eq!(db.get("new").unwrap().unwrap(), b"value");
}

#[test]
fn test_rename_overwrites_destination() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"src_val", None).unwrap();
    db.set("dst", b"dst_val", None).unwrap();
    db.rename("src", "dst").unwrap();

    assert!(db.get("src").unwrap().is_none());
    assert_eq!(db.get("dst").unwrap().unwrap(), b"src_val");
}

#[test]
fn test_rename_preserves_ttl() {
    let db = Db::open_memory().unwrap();
    db.set("old", b"value", Some(Duration::from_secs(60))).unwrap();
    db.rename("old", "new").unwrap();

    let ttl = db.ttl("new").unwrap();
    assert!(ttl >= 58 && ttl <= 60, "RENAME should preserve TTL");
}

#[test]
fn test_rename_self() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();
    db.rename("key", "key").unwrap();
    assert_eq!(db.get("key").unwrap().unwrap(), b"value");
}

#[test]
fn test_rename_nonexistent_source() {
    let db = Db::open_memory().unwrap();
    let result = db.rename("nonexistent", "new");
    assert!(result.is_err());
}

#[test]
fn test_renamenx_success() {
    let db = Db::open_memory().unwrap();
    db.set("old", b"value", None).unwrap();
    assert!(db.renamenx("old", "new").unwrap());
    assert!(db.get("old").unwrap().is_none());
    assert_eq!(db.get("new").unwrap().unwrap(), b"value");
}

#[test]
fn test_renamenx_dest_exists() {
    let db = Db::open_memory().unwrap();
    db.set("old", b"old_val", None).unwrap();
    db.set("new", b"new_val", None).unwrap();
    assert!(!db.renamenx("old", "new").unwrap());
    // Both keys should be unchanged
    assert_eq!(db.get("old").unwrap().unwrap(), b"old_val");
    assert_eq!(db.get("new").unwrap().unwrap(), b"new_val");
}

#[test]
fn test_del_multi_key() {
    let db = Db::open_memory().unwrap();
    db.set("k1", b"v1", None).unwrap();
    db.set("k2", b"v2", None).unwrap();
    db.set("k3", b"v3", None).unwrap();

    assert_eq!(db.del(&["k1", "k2", "nonexistent"]).unwrap(), 2);
    assert!(db.get("k1").unwrap().is_none());
    assert!(db.get("k2").unwrap().is_none());
    assert_eq!(db.get("k3").unwrap().unwrap(), b"v3");
}

#[test]
fn test_randomkey() {
    let db = Db::open_memory().unwrap();

    // Empty db
    assert!(db.randomkey().unwrap().is_none());

    // With keys
    db.set("a", b"1", None).unwrap();
    db.set("b", b"2", None).unwrap();
    let key = db.randomkey().unwrap().unwrap();
    assert!(key == "a" || key == "b");
}

#[test]
fn test_touch_updates_access() {
    let db = Db::open_memory().unwrap();
    db.set("k1", b"v1", None).unwrap();
    db.set("k2", b"v2", None).unwrap();

    // Touch existing keys
    assert_eq!(db.touch(&["k1", "k2", "nonexistent"]).unwrap(), 2);
}

#[test]
fn test_touch_expired_key() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", Some(Duration::from_millis(50))).unwrap();
    std::thread::sleep(Duration::from_millis(100));

    assert_eq!(db.touch(&["key"]).unwrap(), 0);
}

#[test]
fn test_scan_type_filter() {
    let db = Db::open_memory().unwrap();
    db.set("str1", b"v", None).unwrap();
    db.set("str2", b"v", None).unwrap();
    db.hset("hash1", &[("field", &b"val"[..])]).unwrap();

    // Scan only strings
    let (_, keys) = db.scan("0", None, 100, Some("string")).unwrap();
    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&"str1".to_string()));
    assert!(keys.contains(&"str2".to_string()));

    // Scan only hashes
    let (_, keys) = db.scan("0", None, 100, Some("hash")).unwrap();
    assert_eq!(keys.len(), 1);
    assert!(keys.contains(&"hash1".to_string()));

    // Unknown type matches nothing
    let (_, keys) = db.scan("0", None, 100, Some("unknown")).unwrap();
    assert_eq!(keys.len(), 0);
}

#[test]
fn test_scan_invalid_cursor_returns_error() {
    let db = Db::open_memory().unwrap();
    let result = db.scan("garbage", None, 10, None);
    assert!(result.is_err(), "Invalid cursor should return error");
}

#[test]
fn test_expire_nx_flag() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // NX: set expiry only when key has no expiry -- should succeed
    assert!(db.expire_with_condition("key", 60, ExpireCondition::NX).unwrap());
    let ttl = db.ttl("key").unwrap();
    assert!(ttl > 0);

    // NX again: key already has expiry -- should fail
    assert!(!db.expire_with_condition("key", 120, ExpireCondition::NX).unwrap());
    let ttl2 = db.ttl("key").unwrap();
    assert!(ttl2 <= 60, "NX should not update existing TTL");
}

#[test]
fn test_expire_xx_flag() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // XX: set only when key already has expiry -- should fail (no expiry)
    assert!(!db.expire_with_condition("key", 60, ExpireCondition::XX).unwrap());
    assert_eq!(db.ttl("key").unwrap(), -1);

    // Set an expiry first, then XX should succeed
    db.expire("key", 30).unwrap();
    assert!(db.expire_with_condition("key", 60, ExpireCondition::XX).unwrap());
}

#[test]
fn test_expire_gt_flag() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();
    db.expire("key", 30).unwrap();

    // GT: new expiry (60) > current (30) -- should succeed
    assert!(db.expire_with_condition("key", 60, ExpireCondition::GT).unwrap());
    let ttl = db.ttl("key").unwrap();
    assert!(ttl > 30);

    // GT: new expiry (10) < current (~60) -- should fail
    assert!(!db.expire_with_condition("key", 10, ExpireCondition::GT).unwrap());
}

#[test]
fn test_expire_lt_flag() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();
    db.expire("key", 60).unwrap();

    // LT: new expiry (10) < current (60) -- should succeed
    assert!(db.expire_with_condition("key", 10, ExpireCondition::LT).unwrap());
    let ttl = db.ttl("key").unwrap();
    assert!(ttl <= 10);

    // LT: new expiry (120) > current (~10) -- should fail
    assert!(!db.expire_with_condition("key", 120, ExpireCondition::LT).unwrap());
}

#[test]
fn test_persist() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", Some(Duration::from_secs(60))).unwrap();
    assert!(db.persist("key").unwrap());
    assert_eq!(db.ttl("key").unwrap(), -1);

    // Persist on key without expiry
    assert!(!db.persist("key").unwrap());

    // Persist on nonexistent key
    assert!(!db.persist("nonexistent").unwrap());
}

#[test]
fn test_expiretime() {
    let db = Db::open_memory().unwrap();

    // Nonexistent key
    assert_eq!(db.expiretime("nonexistent").unwrap(), -2);

    // Key without expiry
    db.set("key", b"value", None).unwrap();
    assert_eq!(db.expiretime("key").unwrap(), -1);

    // Key with expiry
    db.set("expiring", b"value", Some(Duration::from_secs(60))).unwrap();
    let et = db.expiretime("expiring").unwrap();
    assert!(et > 0, "expiretime should return positive Unix timestamp");
}

#[test]
fn test_pexpiretime() {
    let db = Db::open_memory().unwrap();
    assert_eq!(db.pexpiretime("nonexistent").unwrap(), -2);

    db.set("key", b"value", None).unwrap();
    assert_eq!(db.pexpiretime("key").unwrap(), -1);

    db.set("expiring", b"value", Some(Duration::from_secs(60))).unwrap();
    let pet = db.pexpiretime("expiring").unwrap();
    assert!(pet > 0);
    // pexpiretime should be ~1000x expiretime
    let et = db.expiretime("expiring").unwrap();
    assert!((pet / 1000 - et).abs() <= 1);
}

#[test]
fn test_copy_basic() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"value", Some(Duration::from_secs(60))).unwrap();

    assert!(db.copy("src", "dst", None, false).unwrap());
    assert_eq!(db.get("dst").unwrap().unwrap(), b"value");

    // TTL should be preserved
    let ttl = db.ttl("dst").unwrap();
    assert!(ttl >= 58 && ttl <= 60);
}

#[test]
fn test_copy_replace() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"new", None).unwrap();
    db.set("dst", b"old", None).unwrap();

    // Without REPLACE, should fail
    assert!(!db.copy("src", "dst", None, false).unwrap());
    assert_eq!(db.get("dst").unwrap().unwrap(), b"old");

    // With REPLACE, should succeed
    assert!(db.copy("src", "dst", None, true).unwrap());
    assert_eq!(db.get("dst").unwrap().unwrap(), b"new");
}

