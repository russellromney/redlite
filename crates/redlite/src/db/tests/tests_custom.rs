use crate::db::*;
// --- Session 11: Custom Commands Tests ---

#[test]
fn test_vacuum_no_expired_keys() {
    let db = Db::open_memory().unwrap();
    db.set("key1", b"value1", None).unwrap();
    db.set("key2", b"value2", None).unwrap();

    let deleted = db.vacuum().unwrap();
    assert_eq!(deleted, 0);

    // Keys should still exist
    assert_eq!(db.get("key1").unwrap(), Some(b"value1".to_vec()));
    assert_eq!(db.get("key2").unwrap(), Some(b"value2".to_vec()));
}

#[test]
fn test_vacuum_with_expired_keys() {
    let db = Db::open_memory().unwrap();

    // Set keys with TTL (will expire immediately with 1ms)
    db.set("expired1", b"v1", Some(Duration::from_millis(1)))
        .unwrap();
    db.set("expired2", b"v2", Some(Duration::from_millis(1)))
        .unwrap();
    db.set("permanent", b"v3", None).unwrap();

    // Wait for expiration
    std::thread::sleep(Duration::from_millis(10));

    let deleted = db.vacuum().unwrap();
    assert_eq!(deleted, 2);

    // Permanent key should still exist
    assert_eq!(db.get("permanent").unwrap(), Some(b"v3".to_vec()));
}

#[test]
fn test_vacuum_across_databases() {
    let mut db = Db::open_memory().unwrap();

    // Set expired key in db 0
    db.set("expired0", b"v0", Some(Duration::from_millis(1)))
        .unwrap();

    // Set expired key in db 1
    db.select(1).unwrap();
    db.set("expired1", b"v1", Some(Duration::from_millis(1)))
        .unwrap();

    // Wait for expiration
    std::thread::sleep(Duration::from_millis(10));

    // VACUUM should delete keys from ALL databases
    let deleted = db.vacuum().unwrap();
    assert_eq!(deleted, 2);
}

#[test]
fn test_keyinfo_nonexistent() {
    let db = Db::open_memory().unwrap();
    let info = db.keyinfo("nonexistent").unwrap();
    assert!(info.is_none());
}

#[test]
fn test_keyinfo_string() {
    let db = Db::open_memory().unwrap();
    db.set("mykey", b"myvalue", None).unwrap();

    let info = db.keyinfo("mykey").unwrap().unwrap();
    assert_eq!(info.key_type, KeyType::String);
    assert_eq!(info.ttl, -1); // No expiry
    assert!(info.created_at > 0);
    assert!(info.updated_at > 0);
}

#[test]
fn test_keyinfo_with_ttl() {
    let db = Db::open_memory().unwrap();
    db.set("mykey", b"myvalue", Some(Duration::from_secs(100)))
        .unwrap();

    let info = db.keyinfo("mykey").unwrap().unwrap();
    assert_eq!(info.key_type, KeyType::String);
    // TTL should be approximately 100 seconds (allow some tolerance)
    assert!(info.ttl >= 99 && info.ttl <= 100);
}

#[test]
fn test_keyinfo_hash() {
    let db = Db::open_memory().unwrap();
    db.hset("myhash", &[("field1", b"value1".as_slice())])
        .unwrap();

    let info = db.keyinfo("myhash").unwrap().unwrap();
    assert_eq!(info.key_type, KeyType::Hash);
    assert_eq!(info.ttl, -1);
}

#[test]
fn test_keyinfo_list() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();

    let info = db.keyinfo("mylist").unwrap().unwrap();
    assert_eq!(info.key_type, KeyType::List);
    assert_eq!(info.ttl, -1);
}

#[test]
fn test_keyinfo_set() {
    let db = Db::open_memory().unwrap();
    db.sadd("myset", &[b"member1", b"member2"]).unwrap();

    let info = db.keyinfo("myset").unwrap().unwrap();
    assert_eq!(info.key_type, KeyType::Set);
    assert_eq!(info.ttl, -1);
}

#[test]
fn test_keyinfo_zset() {
    let db = Db::open_memory().unwrap();
    db.zadd("myzset", &[ZMember::new(1.0, b"member1".to_vec())])
        .unwrap();

    let info = db.keyinfo("myzset").unwrap().unwrap();
    assert_eq!(info.key_type, KeyType::ZSet);
    assert_eq!(info.ttl, -1);
}

#[test]
fn test_keyinfo_expired_key() {
    let db = Db::open_memory().unwrap();
    db.set("expired", b"value", Some(Duration::from_millis(1)))
        .unwrap();

    // Wait for expiration
    std::thread::sleep(Duration::from_millis(10));

    // KEYINFO should return None for expired keys (and delete them)
    let info = db.keyinfo("expired").unwrap();
    assert!(info.is_none());
}

