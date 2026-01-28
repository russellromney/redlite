use crate::db::*;
// --- Session 26: Additional Command Tests ---

#[test]
fn test_getex_with_ex() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // Get with EX option
    let result = db
        .getex("key", Some(GetExOption::Ex(10)))
        .unwrap();
    assert_eq!(result, Some(b"value".to_vec()));

    // Check TTL was set
    let ttl = db.ttl("key").unwrap();
    assert!(ttl >= 9 && ttl <= 10);
}

#[test]
fn test_getex_with_px() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // Get with PX option
    let result = db
        .getex("key", Some(GetExOption::Px(5000)))
        .unwrap();
    assert_eq!(result, Some(b"value".to_vec()));

    // Check TTL was set
    let pttl = db.pttl("key").unwrap();
    assert!(pttl >= 4900 && pttl <= 5000);
}

#[test]
fn test_getex_with_persist() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", Some(Duration::from_secs(60))).unwrap();

    // Get with PERSIST option
    let result = db
        .getex("key", Some(GetExOption::Persist))
        .unwrap();
    assert_eq!(result, Some(b"value".to_vec()));

    // Check TTL was removed
    let ttl = db.ttl("key").unwrap();
    assert_eq!(ttl, -1);
}

#[test]
fn test_getex_nonexistent() {
    let db = Db::open_memory().unwrap();
    let result = db.getex("nonexistent", None).unwrap();
    assert_eq!(result, None);
}

#[test]
fn test_getdel() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // Get and delete
    let result = db.getdel("key").unwrap();
    assert_eq!(result, Some(b"value".to_vec()));

    // Verify deleted
    let result = db.get("key").unwrap();
    assert_eq!(result, None);
}

#[test]
fn test_getdel_nonexistent() {
    let db = Db::open_memory().unwrap();
    let result = db.getdel("nonexistent").unwrap();
    assert_eq!(result, None);
}

#[test]
fn test_setex() {
    let db = Db::open_memory().unwrap();
    db.setex("key", 10, b"value").unwrap();

    let value = db.get("key").unwrap();
    assert_eq!(value, Some(b"value".to_vec()));

    let ttl = db.ttl("key").unwrap();
    assert!(ttl >= 9 && ttl <= 10);
}

#[test]
fn test_setex_invalid_time() {
    let db = Db::open_memory().unwrap();
    let result = db.setex("key", 0, b"value");
    assert!(matches!(result, Err(KvError::InvalidExpireTime)));

    let result = db.setex("key", -1, b"value");
    assert!(matches!(result, Err(KvError::InvalidExpireTime)));
}

#[test]
fn test_psetex() {
    let db = Db::open_memory().unwrap();
    db.psetex("key", 5000, b"value").unwrap();

    let value = db.get("key").unwrap();
    assert_eq!(value, Some(b"value".to_vec()));

    let pttl = db.pttl("key").unwrap();
    assert!(pttl >= 4900 && pttl <= 5000);
}

#[test]
fn test_psetex_invalid_time() {
    let db = Db::open_memory().unwrap();
    let result = db.psetex("key", 0, b"value");
    assert!(matches!(result, Err(KvError::InvalidExpireTime)));
}

#[test]
fn test_persist() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", Some(Duration::from_secs(60))).unwrap();

    // Verify TTL exists
    let ttl = db.ttl("key").unwrap();
    assert!(ttl > 0);

    // Persist
    let result = db.persist("key").unwrap();
    assert!(result);

    // Verify TTL removed
    let ttl = db.ttl("key").unwrap();
    assert_eq!(ttl, -1);
}

#[test]
fn test_persist_nonexistent() {
    let db = Db::open_memory().unwrap();
    let result = db.persist("nonexistent").unwrap();
    assert!(!result);
}

#[test]
fn test_pexpire() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    let result = db.pexpire("key", 5000).unwrap();
    assert!(result);

    let pttl = db.pttl("key").unwrap();
    assert!(pttl >= 4900 && pttl <= 5000);
}

#[test]
fn test_expireat() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // Set expiration 60 seconds in the future
    let future_ts = (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() + 60) as i64;

    let result = db.expireat("key", future_ts).unwrap();
    assert!(result);

    let ttl = db.ttl("key").unwrap();
    assert!(ttl >= 58 && ttl <= 60);
}

#[test]
fn test_pexpireat() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // Set expiration 60 seconds in the future (in ms)
    let future_ts = (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() + 60000) as i64;

    let result = db.pexpireat("key", future_ts).unwrap();
    assert!(result);

    let pttl = db.pttl("key").unwrap();
    assert!(pttl >= 59000 && pttl <= 60000);
}

#[test]
fn test_rename() {
    let db = Db::open_memory().unwrap();
    db.set("oldkey", b"value", None).unwrap();

    db.rename("oldkey", "newkey").unwrap();

    // Old key should not exist
    let old = db.get("oldkey").unwrap();
    assert_eq!(old, None);

    // New key should have the value
    let new = db.get("newkey").unwrap();
    assert_eq!(new, Some(b"value".to_vec()));
}

#[test]
fn test_rename_nonexistent() {
    let db = Db::open_memory().unwrap();
    let result = db.rename("nonexistent", "newkey");
    assert!(matches!(result, Err(KvError::NoSuchKey)));
}

#[test]
fn test_rename_overwrites_dest() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"src_value", None).unwrap();
    db.set("dest", b"dest_value", None).unwrap();

    db.rename("src", "dest").unwrap();

    // Dest should have src's value
    let value = db.get("dest").unwrap();
    assert_eq!(value, Some(b"src_value".to_vec()));

    // Src should not exist
    let src = db.get("src").unwrap();
    assert_eq!(src, None);
}

#[test]
fn test_renamenx() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"value", None).unwrap();

    let result = db.renamenx("src", "dest").unwrap();
    assert!(result);

    // Src should not exist
    let src = db.get("src").unwrap();
    assert_eq!(src, None);

    // Dest should have the value
    let dest = db.get("dest").unwrap();
    assert_eq!(dest, Some(b"value".to_vec()));
}

#[test]
fn test_renamenx_dest_exists() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"src_value", None).unwrap();
    db.set("dest", b"dest_value", None).unwrap();

    let result = db.renamenx("src", "dest").unwrap();
    assert!(!result);

    // Both keys should still exist with original values
    let src = db.get("src").unwrap();
    assert_eq!(src, Some(b"src_value".to_vec()));

    let dest = db.get("dest").unwrap();
    assert_eq!(dest, Some(b"dest_value".to_vec()));
}

#[test]
fn test_renamenx_nonexistent() {
    let db = Db::open_memory().unwrap();
    let result = db.renamenx("nonexistent", "dest");
    assert!(matches!(result, Err(KvError::NoSuchKey)));
}

