use crate::db::*;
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
    let (cursor, keys) = db.scan("0", None, 10).unwrap();
    assert_eq!(keys.len(), 10);
    assert_ne!(cursor, "0"); // Not done yet

    // Continue scanning
    let (cursor2, keys2) = db.scan(&cursor, None, 10).unwrap();
    assert_eq!(keys2.len(), 10);

    // Final scan
    let (cursor3, keys3) = db.scan(&cursor2, None, 10).unwrap();
    assert_eq!(keys3.len(), 5);
    assert_eq!(cursor3, "0"); // Done
}

#[test]
fn test_scan_match() {
    let db = Db::open_memory().unwrap();

    db.set("user:1", b"v", None).unwrap();
    db.set("user:2", b"v", None).unwrap();
    db.set("other:1", b"v", None).unwrap();

    let (_, keys) = db.scan("0", Some("user:*"), 100).unwrap();
    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&"user:1".to_string()));
    assert!(keys.contains(&"user:2".to_string()));
}

#[test]
fn test_scan_empty() {
    let db = Db::open_memory().unwrap();

    let (cursor, keys) = db.scan("0", None, 10).unwrap();
    assert_eq!(cursor, "0");
    assert!(keys.is_empty());
}

