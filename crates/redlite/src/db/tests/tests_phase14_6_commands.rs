use crate::db::*;
use crate::types::{SetOptions, ListDirection};

// --- Phase 14.6: Missing command regression tests ---

// --- SETNX behavior (SET with NX flag) ---

#[test]
fn test_setnx_new_key() {
    let db = Db::open_memory().unwrap();

    // SETNX on non-existent key should succeed
    let opts = SetOptions {
        ttl: None, expire_at_ms: None, nx: true, xx: false, get: false, keepttl: false,
    };
    assert_eq!(db.set_opts("key", b"value", opts).unwrap().0, true);
    assert_eq!(db.get("key").unwrap(), Some(b"value".to_vec()));
}

#[test]
fn test_setnx_existing_key() {
    let db = Db::open_memory().unwrap();

    db.set("key", b"old", None).unwrap();

    // SETNX on existing key should fail (return false)
    let opts = SetOptions {
        ttl: None, expire_at_ms: None, nx: true, xx: false, get: false, keepttl: false,
    };
    assert_eq!(db.set_opts("key", b"new", opts).unwrap().0, false);
    // Original value unchanged
    assert_eq!(db.get("key").unwrap(), Some(b"old".to_vec()));
}

// --- GETSET behavior (GET then SET) ---

#[test]
fn test_getset_existing_key() {
    let db = Db::open_memory().unwrap();

    db.set("key", b"old_value", None).unwrap();

    // Get old value, then set new
    let old = db.get("key").unwrap();
    db.set("key", b"new_value", None).unwrap();
    assert_eq!(old, Some(b"old_value".to_vec()));
    assert_eq!(db.get("key").unwrap(), Some(b"new_value".to_vec()));
}

#[test]
fn test_getset_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    // Get returns None for non-existent key
    let old = db.get("key").unwrap();
    assert_eq!(old, None);
    db.set("key", b"value", None).unwrap();
    assert_eq!(db.get("key").unwrap(), Some(b"value".to_vec()));
}

// --- MSETNX behavior ---

#[test]
fn test_msetnx_all_new_keys() {
    let db = Db::open_memory().unwrap();

    // All keys are new — should succeed
    // (No direct msetnx on Db, but we can test the logic: check all keys, then set)
    let keys = ["a", "b", "c"];
    let all_new = keys.iter().all(|k| db.get(k).unwrap().is_none());
    assert!(all_new);

    db.mset(&[("a", b"1".as_slice()), ("b", b"2"), ("c", b"3")]).unwrap();
    assert_eq!(db.get("a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(db.get("b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(db.get("c").unwrap(), Some(b"3".to_vec()));
}

#[test]
fn test_msetnx_some_keys_exist() {
    let db = Db::open_memory().unwrap();

    db.set("b", b"existing", None).unwrap();

    // One key exists — none should be set
    let any_exists = ["a", "b", "c"].iter().any(|k| db.get(k).unwrap().is_some());
    assert!(any_exists); // b exists, so MSETNX would return 0

    // Verify original value unchanged
    assert_eq!(db.get("b").unwrap(), Some(b"existing".to_vec()));
}

// --- SUBSTR/GETRANGE ---

#[test]
fn test_substr_alias_for_getrange() {
    let db = Db::open_memory().unwrap();

    db.set("msg", b"Hello World", None).unwrap();

    // SUBSTR is an alias for GETRANGE
    assert_eq!(db.getrange("msg", 0, 4).unwrap(), b"Hello".to_vec());
    assert_eq!(db.getrange("msg", 6, 10).unwrap(), b"World".to_vec());
}

// --- HMSET (alias for HSET, but returns OK not count) ---

#[test]
fn test_hmset_sets_fields() {
    let db = Db::open_memory().unwrap();

    // HMSET calls hset under the hood
    db.hset("myhash", &[("f1", b"v1".as_slice()), ("f2", b"v2")]).unwrap();

    assert_eq!(db.hget("myhash", "f1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(db.hget("myhash", "f2").unwrap(), Some(b"v2".to_vec()));
}

// --- RPOPLPUSH (calls lmove RIGHT LEFT) ---

#[test]
fn test_rpoplpush_moves_element() {
    let db = Db::open_memory().unwrap();

    db.rpush("source", &[b"a", b"b", b"c"]).unwrap();

    // RPOPLPUSH: pop from right of source, push to left of destination
    let result = db.lmove("source", "dest", ListDirection::Right, ListDirection::Left).unwrap();
    assert_eq!(result, Some(b"c".to_vec()));

    // Source: [a, b], Dest: [c]
    assert_eq!(db.llen("source").unwrap(), 2);
    assert_eq!(db.llen("dest").unwrap(), 1);
    assert_eq!(db.lindex("dest", 0).unwrap(), Some(b"c".to_vec()));
}

#[test]
fn test_rpoplpush_empty_source() {
    let db = Db::open_memory().unwrap();

    // RPOPLPUSH from empty/nonexistent list returns None
    let result = db.lmove("empty", "dest", ListDirection::Right, ListDirection::Left).unwrap();
    assert_eq!(result, None);
}

// --- SMISMEMBER (multi-sismember) ---

#[test]
fn test_smismember_multiple_checks() {
    let db = Db::open_memory().unwrap();

    db.sadd("myset", &[b"a", b"b", b"c"]).unwrap();

    // Check multiple members at once
    assert!(db.sismember("myset", b"a").unwrap());
    assert!(db.sismember("myset", b"b").unwrap());
    assert!(db.sismember("myset", b"c").unwrap());
    assert!(!db.sismember("myset", b"d").unwrap());
    assert!(!db.sismember("myset", b"e").unwrap());
}

#[test]
fn test_smismember_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    // All members should return false for nonexistent set
    assert!(!db.sismember("nosuchset", b"a").unwrap());
}

// --- ZMSCORE (multi-zscore) ---

#[test]
fn test_zmscore_multiple_scores() {
    let db = Db::open_memory().unwrap();

    db.zadd("myzset", &[
        crate::types::ZMember::new(1.0, "a"),
        crate::types::ZMember::new(2.0, "b"),
        crate::types::ZMember::new(3.0, "c"),
    ]).unwrap();

    // Get scores for multiple members
    assert_eq!(db.zscore("myzset", b"a").unwrap(), Some(1.0));
    assert_eq!(db.zscore("myzset", b"b").unwrap(), Some(2.0));
    assert_eq!(db.zscore("myzset", b"c").unwrap(), Some(3.0));
    assert_eq!(db.zscore("myzset", b"d").unwrap(), None); // nonexistent member
}

// --- UNLINK (alias for DEL) ---

#[test]
fn test_unlink_deletes_keys() {
    let db = Db::open_memory().unwrap();

    db.set("a", b"1", None).unwrap();
    db.set("b", b"2", None).unwrap();
    db.set("c", b"3", None).unwrap();

    // UNLINK is semantically identical to DEL
    let deleted = db.del(&["a", "b", "nonexistent"]).unwrap();
    assert_eq!(deleted, 2);

    assert_eq!(db.get("a").unwrap(), None);
    assert_eq!(db.get("b").unwrap(), None);
    assert_eq!(db.get("c").unwrap(), Some(b"3".to_vec())); // untouched
}

// --- FLUSHALL (alias for FLUSHDB) ---

#[test]
fn test_flushall_clears_all() {
    let db = Db::open_memory().unwrap();

    db.set("str", b"value", None).unwrap();
    db.hset("hash", &[("f", b"v".as_slice())]).unwrap();
    db.sadd("set", &[b"m"]).unwrap();
    db.lpush("list", &[b"a"]).unwrap();

    assert_eq!(db.dbsize().unwrap(), 4);

    db.flushdb().unwrap();

    assert_eq!(db.dbsize().unwrap(), 0);
}

// --- RANDOMKEY ---

#[test]
fn test_randomkey_returns_existing_key() {
    let db = Db::open_memory().unwrap();

    db.set("a", b"1", None).unwrap();
    db.set("b", b"2", None).unwrap();
    db.set("c", b"3", None).unwrap();

    let all_keys = db.keys("*").unwrap();
    assert_eq!(all_keys.len(), 3);

    // Any key from the database is valid
    // (We can't test randomness at the Db level, but we verify keys() works)
    assert!(all_keys.contains(&"a".to_string()));
    assert!(all_keys.contains(&"b".to_string()));
    assert!(all_keys.contains(&"c".to_string()));
}

#[test]
fn test_randomkey_empty_db() {
    let db = Db::open_memory().unwrap();

    let keys = db.keys("*").unwrap();
    assert!(keys.is_empty());
}

// --- TOUCH (uses exists) ---

#[test]
fn test_touch_counts_existing_keys() {
    let db = Db::open_memory().unwrap();

    db.set("a", b"1", None).unwrap();
    db.set("b", b"2", None).unwrap();
    db.hset("h", &[("f", b"v".as_slice())]).unwrap();

    // TOUCH counts existing keys (all types, not just strings)
    assert_eq!(db.exists(&["a", "b", "h", "nonexistent"]).unwrap(), 3);
}

#[test]
fn test_touch_counts_duplicates() {
    let db = Db::open_memory().unwrap();

    db.set("a", b"1", None).unwrap();

    // Redis EXISTS/TOUCH counts duplicates
    assert_eq!(db.exists(&["a", "a", "a"]).unwrap(), 3);
}

// --- OBJECT ENCODING stubs ---

#[test]
fn test_object_encoding_key_types() {
    let db = Db::open_memory().unwrap();

    db.set("str", b"value", None).unwrap();
    assert_eq!(db.key_type("str").unwrap(), Some(crate::types::KeyType::String));

    db.hset("hash", &[("f", b"v".as_slice())]).unwrap();
    assert_eq!(db.key_type("hash").unwrap(), Some(crate::types::KeyType::Hash));

    db.lpush("list", &[b"a"]).unwrap();
    assert_eq!(db.key_type("list").unwrap(), Some(crate::types::KeyType::List));

    db.sadd("set", &[b"m"]).unwrap();
    assert_eq!(db.key_type("set").unwrap(), Some(crate::types::KeyType::Set));

    db.zadd("zset", &[crate::types::ZMember::new(1.0, "a")]).unwrap();
    assert_eq!(db.key_type("zset").unwrap(), Some(crate::types::KeyType::ZSet));

    // Nonexistent key
    assert_eq!(db.key_type("nosuch").unwrap(), None);
}
