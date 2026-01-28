use crate::db::*;
// --- Session 10: Server Operations tests ---

#[test]
fn test_dbsize_empty() {
    let db = Db::open_memory().unwrap();
    assert_eq!(db.dbsize().unwrap(), 0);
}

#[test]
fn test_dbsize_with_keys() {
    let db = Db::open_memory().unwrap();
    db.set("key1", b"value1", None).unwrap();
    db.set("key2", b"value2", None).unwrap();
    db.set("key3", b"value3", None).unwrap();
    assert_eq!(db.dbsize().unwrap(), 3);
}

#[test]
fn test_dbsize_excludes_expired() {
    let db = Db::open_memory().unwrap();
    db.set("key1", b"value1", None).unwrap();
    db.set("key2", b"value2", Some(std::time::Duration::from_millis(1)))
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(10));
    assert_eq!(db.dbsize().unwrap(), 1);
}

#[test]
fn test_dbsize_multiple_types() {
    let db = Db::open_memory().unwrap();
    db.set("string", b"value", None).unwrap();
    db.hset("hash", &[("field", b"value".as_slice())]).unwrap();
    db.lpush("list", &[b"item".as_slice()]).unwrap();
    db.sadd("set", &[b"member".as_slice()]).unwrap();
    db.zadd("zset", &[ZMember::new(1.0, "member")]).unwrap();
    assert_eq!(db.dbsize().unwrap(), 5);
}

#[test]
fn test_flushdb_empty() {
    let db = Db::open_memory().unwrap();
    db.flushdb().unwrap();
    assert_eq!(db.dbsize().unwrap(), 0);
}

#[test]
fn test_flushdb_with_keys() {
    let db = Db::open_memory().unwrap();
    db.set("key1", b"value1", None).unwrap();
    db.set("key2", b"value2", None).unwrap();
    db.hset("hash", &[("field", b"value".as_slice())]).unwrap();
    assert_eq!(db.dbsize().unwrap(), 3);

    db.flushdb().unwrap();
    assert_eq!(db.dbsize().unwrap(), 0);
    assert!(db.get("key1").unwrap().is_none());
}

#[test]
fn test_select_valid() {
    let mut db = Db::open_memory().unwrap();
    assert_eq!(db.current_db(), 0);
    db.select(5).unwrap();
    assert_eq!(db.current_db(), 5);
    db.select(15).unwrap();
    assert_eq!(db.current_db(), 15);
    db.select(0).unwrap();
    assert_eq!(db.current_db(), 0);
}

#[test]
fn test_select_invalid() {
    let mut db = Db::open_memory().unwrap();
    assert!(db.select(-1).is_err());
    assert!(db.select(16).is_err());
    assert!(db.select(100).is_err());
}

#[test]
fn test_select_database_isolation() {
    let mut db = Db::open_memory().unwrap();

    // Set key in db 0
    db.set("key", b"value0", None).unwrap();
    assert_eq!(db.get("key").unwrap(), Some(b"value0".to_vec()));

    // Switch to db 1 - key shouldn't exist
    db.select(1).unwrap();
    assert!(db.get("key").unwrap().is_none());

    // Set different value in db 1
    db.set("key", b"value1", None).unwrap();
    assert_eq!(db.get("key").unwrap(), Some(b"value1".to_vec()));

    // Switch back to db 0 - original value should still be there
    db.select(0).unwrap();
    assert_eq!(db.get("key").unwrap(), Some(b"value0".to_vec()));
}

#[test]
fn test_flushdb_only_current_db() {
    let mut db = Db::open_memory().unwrap();

    // Set key in db 0
    db.set("key0", b"value0", None).unwrap();

    // Set key in db 1
    db.select(1).unwrap();
    db.set("key1", b"value1", None).unwrap();

    // Flush db 1
    db.flushdb().unwrap();
    assert_eq!(db.dbsize().unwrap(), 0);
    assert!(db.get("key1").unwrap().is_none());

    // db 0 should still have its key
    db.select(0).unwrap();
    assert_eq!(db.dbsize().unwrap(), 1);
    assert_eq!(db.get("key0").unwrap(), Some(b"value0".to_vec()));
}

#[test]
fn test_dbsize_per_database() {
    let mut db = Db::open_memory().unwrap();

    // Add keys to db 0
    db.set("key1", b"value1", None).unwrap();
    db.set("key2", b"value2", None).unwrap();
    assert_eq!(db.dbsize().unwrap(), 2);

    // Switch to db 1 and add keys
    db.select(1).unwrap();
    assert_eq!(db.dbsize().unwrap(), 0);
    db.set("key3", b"value3", None).unwrap();
    assert_eq!(db.dbsize().unwrap(), 1);

    // Verify db 0 still has 2 keys
    db.select(0).unwrap();
    assert_eq!(db.dbsize().unwrap(), 2);
}

