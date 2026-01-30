use crate::db::*;
use std::time::Duration;

// --- EXPIRETIME tests ---

#[test]
fn test_expiretime_missing_key() {
    let db = Db::open_memory().unwrap();
    assert_eq!(db.expiretime("nonexistent").unwrap(), -2);
}

#[test]
fn test_expiretime_no_ttl() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();
    assert_eq!(db.expiretime("key").unwrap(), -1);
}

#[test]
fn test_expiretime_with_ttl() {
    let db = Db::open_memory().unwrap();
    // Set a key with 60 second TTL
    db.set("key", b"value", Some(Duration::from_secs(60))).unwrap();

    let et = db.expiretime("key").unwrap();
    // Should be approximately now + 60 seconds (in unix seconds)
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;

    // Allow a 2-second window
    assert!(et >= now_secs + 58 && et <= now_secs + 62,
        "expiretime {} should be near {}", et, now_secs + 60);
}

// --- PEXPIRETIME tests ---

#[test]
fn test_pexpiretime_missing_key() {
    let db = Db::open_memory().unwrap();
    assert_eq!(db.pexpiretime("nonexistent").unwrap(), -2);
}

#[test]
fn test_pexpiretime_no_ttl() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();
    assert_eq!(db.pexpiretime("key").unwrap(), -1);
}

#[test]
fn test_pexpiretime_with_ttl() {
    let db = Db::open_memory().unwrap();
    // Set a key with 60 second TTL
    db.set("key", b"value", Some(Duration::from_secs(60))).unwrap();

    let pet = db.pexpiretime("key").unwrap();
    // Should be approximately now + 60000 ms (in unix milliseconds)
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    // Allow a 2-second window (2000ms)
    assert!(pet >= now_ms + 58000 && pet <= now_ms + 62000,
        "pexpiretime {} should be near {}", pet, now_ms + 60000);
}

// --- COPY tests ---

#[test]
fn test_copy_string() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"hello", None).unwrap();

    // Copy src -> dst
    assert!(db.copy("src", "dst", None, false).unwrap());

    // Both keys should exist with same value
    assert_eq!(db.get("src").unwrap(), Some(b"hello".to_vec()));
    assert_eq!(db.get("dst").unwrap(), Some(b"hello".to_vec()));
}

#[test]
fn test_copy_missing_source() {
    let db = Db::open_memory().unwrap();
    assert!(!db.copy("nonexistent", "dst", None, false).unwrap());
}

#[test]
fn test_copy_dest_exists_no_replace() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"hello", None).unwrap();
    db.set("dst", b"world", None).unwrap();

    // Copy without REPLACE should fail
    assert!(!db.copy("src", "dst", None, false).unwrap());

    // dst should remain unchanged
    assert_eq!(db.get("dst").unwrap(), Some(b"world".to_vec()));
}

#[test]
fn test_copy_dest_exists_with_replace() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"hello", None).unwrap();
    db.set("dst", b"world", None).unwrap();

    // Copy with REPLACE should succeed
    assert!(db.copy("src", "dst", None, true).unwrap());

    // dst should have src's value
    assert_eq!(db.get("dst").unwrap(), Some(b"hello".to_vec()));
}

#[test]
fn test_copy_hash() {
    let db = Db::open_memory().unwrap();
    db.hset("src", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    assert!(db.copy("src", "dst", None, false).unwrap());

    assert_eq!(db.hget("dst", "f1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(db.hget("dst", "f2").unwrap(), Some(b"v2".to_vec()));
}

#[test]
fn test_copy_preserves_ttl() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"hello", Some(Duration::from_secs(60))).unwrap();

    assert!(db.copy("src", "dst", None, false).unwrap());

    // dst should also have a TTL
    let ttl = db.ttl("dst").unwrap();
    assert!(ttl >= 58 && ttl <= 60, "copied key TTL {} should be near 60", ttl);
}

#[test]
fn test_copy_cross_db() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"hello", None).unwrap();

    // Copy to db 1
    assert!(db.copy("src", "dst", Some(1), false).unwrap());

    // src still in db 0
    assert_eq!(db.get("src").unwrap(), Some(b"hello".to_vec()));

    // dst should be in db 1
    let mut db1 = db.session();
    db1.select(1).unwrap();
    assert_eq!(db1.get("dst").unwrap(), Some(b"hello".to_vec()));
}

// --- HSTRLEN tests ---

#[test]
fn test_hstrlen_basic() {
    let db = Db::open_memory().unwrap();
    db.hset("myhash", &[("name", b"hello".as_slice())]).unwrap();

    assert_eq!(db.hstrlen("myhash", "name").unwrap(), 5);
}

#[test]
fn test_hstrlen_missing_field() {
    let db = Db::open_memory().unwrap();
    db.hset("myhash", &[("name", b"hello".as_slice())]).unwrap();

    assert_eq!(db.hstrlen("myhash", "nonexistent").unwrap(), 0);
}

#[test]
fn test_hstrlen_missing_key() {
    let db = Db::open_memory().unwrap();
    assert_eq!(db.hstrlen("nonexistent", "field").unwrap(), 0);
}

#[test]
fn test_hstrlen_empty_value() {
    let db = Db::open_memory().unwrap();
    db.hset("myhash", &[("empty", b"".as_slice())]).unwrap();

    assert_eq!(db.hstrlen("myhash", "empty").unwrap(), 0);
}

#[test]
fn test_hstrlen_various_lengths() {
    let db = Db::open_memory().unwrap();
    db.hset("myhash", &[
        ("short", b"hi".as_slice()),
        ("medium", b"hello world".as_slice()),
        ("long", b"the quick brown fox jumps over the lazy dog".as_slice()),
    ]).unwrap();

    assert_eq!(db.hstrlen("myhash", "short").unwrap(), 2);
    assert_eq!(db.hstrlen("myhash", "medium").unwrap(), 11);
    assert_eq!(db.hstrlen("myhash", "long").unwrap(), 43);
}
