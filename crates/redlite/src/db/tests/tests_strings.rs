use crate::db::*;
use super::{cleanup_db, temp_db_path};
// --- Session 3: String operations tests ---

#[test]
fn test_incr() {
    let db = Db::open_memory().unwrap();

    // Increment non-existent key (starts at 0)
    assert_eq!(db.incr("counter").unwrap(), 1);
    assert_eq!(db.incr("counter").unwrap(), 2);
    assert_eq!(db.incr("counter").unwrap(), 3);

    // Increment existing integer
    db.set("num", b"10", None).unwrap();
    assert_eq!(db.incr("num").unwrap(), 11);
}

#[test]
fn test_incr_not_integer() {
    let db = Db::open_memory().unwrap();

    db.set("str", b"hello", None).unwrap();
    assert!(db.incr("str").is_err());
}

#[test]
fn test_decr() {
    let db = Db::open_memory().unwrap();

    // Decrement non-existent key (starts at 0)
    assert_eq!(db.decr("counter").unwrap(), -1);
    assert_eq!(db.decr("counter").unwrap(), -2);

    // Decrement existing integer
    db.set("num", b"10", None).unwrap();
    assert_eq!(db.decr("num").unwrap(), 9);
}

#[test]
fn test_incrby() {
    let db = Db::open_memory().unwrap();

    assert_eq!(db.incrby("counter", 5).unwrap(), 5);
    assert_eq!(db.incrby("counter", 10).unwrap(), 15);
    assert_eq!(db.incrby("counter", -3).unwrap(), 12);
}

#[test]
fn test_decrby() {
    let db = Db::open_memory().unwrap();

    db.set("num", b"100", None).unwrap();
    assert_eq!(db.decrby("num", 30).unwrap(), 70);
    assert_eq!(db.decrby("num", 80).unwrap(), -10);
}

#[test]
fn test_incrbyfloat() {
    let db = Db::open_memory().unwrap();

    // Start from 0
    let result = db.incrbyfloat("float", 0.1).unwrap();
    assert!(result.starts_with("0.1"));

    // Increment existing float
    db.set("pi", b"3.14", None).unwrap();
    let result = db.incrbyfloat("pi", 0.01).unwrap();
    assert!(result.starts_with("3.15"));
}

#[test]
fn test_mget() {
    let db = Db::open_memory().unwrap();

    db.set("a", b"1", None).unwrap();
    db.set("b", b"2", None).unwrap();
    db.set("c", b"3", None).unwrap();

    let values = db.mget(&["a", "b", "c", "d"]);
    assert_eq!(values.len(), 4);
    assert_eq!(values[0], Some(b"1".to_vec()));
    assert_eq!(values[1], Some(b"2".to_vec()));
    assert_eq!(values[2], Some(b"3".to_vec()));
    assert_eq!(values[3], None);
}

#[test]
fn test_mset() {
    let db = Db::open_memory().unwrap();

    db.mset(&[("a", b"1"), ("b", b"2"), ("c", b"3")]).unwrap();

    assert_eq!(db.get("a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(db.get("b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(db.get("c").unwrap(), Some(b"3".to_vec()));
}

#[test]
fn test_append() {
    let db = Db::open_memory().unwrap();

    // Append to non-existent key (creates it)
    assert_eq!(db.append("msg", b"Hello").unwrap(), 5);
    assert_eq!(db.get("msg").unwrap(), Some(b"Hello".to_vec()));

    // Append to existing key
    assert_eq!(db.append("msg", b" World").unwrap(), 11);
    assert_eq!(db.get("msg").unwrap(), Some(b"Hello World".to_vec()));
}

#[test]
fn test_strlen() {
    let db = Db::open_memory().unwrap();

    // Non-existent key
    assert_eq!(db.strlen("nonexistent").unwrap(), 0);

    // Existing key
    db.set("msg", b"Hello", None).unwrap();
    assert_eq!(db.strlen("msg").unwrap(), 5);

    // Empty string
    db.set("empty", b"", None).unwrap();
    assert_eq!(db.strlen("empty").unwrap(), 0);
}

#[test]
fn test_getrange() {
    let db = Db::open_memory().unwrap();

    db.set("msg", b"Hello World", None).unwrap();

    // Normal range
    assert_eq!(db.getrange("msg", 0, 4).unwrap(), b"Hello".to_vec());

    // Negative indices
    assert_eq!(db.getrange("msg", -5, -1).unwrap(), b"World".to_vec());

    // Out of range
    assert_eq!(db.getrange("msg", 0, 100).unwrap(), b"Hello World".to_vec());

    // Non-existent key
    assert_eq!(db.getrange("nonexistent", 0, 10).unwrap(), Vec::<u8>::new());
}

#[test]
fn test_setrange() {
    let db = Db::open_memory().unwrap();

    // Set on non-existent key (pads with zeros)
    assert_eq!(db.setrange("key", 5, b"Hello").unwrap(), 10);
    let value = db.get("key").unwrap().unwrap();
    assert_eq!(value.len(), 10);
    assert_eq!(&value[5..], b"Hello");

    // Overwrite existing
    db.set("msg", b"Hello World", None).unwrap();
    assert_eq!(db.setrange("msg", 6, b"Redis").unwrap(), 11);
    assert_eq!(db.get("msg").unwrap(), Some(b"Hello Redis".to_vec()));

    // Extend existing
    assert_eq!(db.setrange("msg", 11, b"!!!").unwrap(), 14);
    assert_eq!(db.get("msg").unwrap(), Some(b"Hello Redis!!!".to_vec()));
}

#[test]
fn test_setrange_negative_offset() {
    let db = Db::open_memory().unwrap();

    assert!(db.setrange("key", -1, b"value").is_err());
}

// --- Session 3: Disk tests for string operations ---

#[test]
fn test_disk_incr_decr() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    // INCR on non-existent creates with value 1
    assert_eq!(db.incr("counter").unwrap(), 1);
    assert_eq!(db.incr("counter").unwrap(), 2);

    // DECR
    assert_eq!(db.decr("counter").unwrap(), 1);
    assert_eq!(db.decr("counter").unwrap(), 0);
    assert_eq!(db.decr("counter").unwrap(), -1);

    cleanup_db(&path);
}

#[test]
fn test_disk_incrby() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.set("counter", b"100", None).unwrap();

    assert_eq!(db.incrby("counter", 50).unwrap(), 150);
    assert_eq!(db.decrby("counter", 30).unwrap(), 120);
    assert_eq!(db.incrby("counter", -20).unwrap(), 100);

    cleanup_db(&path);
}

#[test]
fn test_disk_incrbyfloat() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.set("pi", b"3.14", None).unwrap();

    let result: f64 = db.incrbyfloat("pi", 0.01).unwrap().parse().unwrap();
    assert!((result - 3.15).abs() < 0.001);

    // Negative increment
    let result: f64 = db.incrbyfloat("pi", -0.15).unwrap().parse().unwrap();
    assert!((result - 3.0).abs() < 0.001);

    cleanup_db(&path);
}

#[test]
fn test_disk_mget_mset() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    // MSET
    db.mset(&[("a", b"1".as_slice()), ("b", b"2"), ("c", b"3")])
        .unwrap();

    // MGET
    let results = db.mget(&["a", "b", "c", "d"]);
    assert_eq!(results[0], Some(b"1".to_vec()));
    assert_eq!(results[1], Some(b"2".to_vec()));
    assert_eq!(results[2], Some(b"3".to_vec()));
    assert_eq!(results[3], None);

    cleanup_db(&path);
}

#[test]
fn test_disk_append_strlen() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    // APPEND to non-existent creates key
    assert_eq!(db.append("msg", b"Hello").unwrap(), 5);
    assert_eq!(db.append("msg", b" World").unwrap(), 11);
    assert_eq!(db.get("msg").unwrap(), Some(b"Hello World".to_vec()));

    // STRLEN
    assert_eq!(db.strlen("msg").unwrap(), 11);
    assert_eq!(db.strlen("nonexistent").unwrap(), 0);

    cleanup_db(&path);
}

#[test]
fn test_disk_getrange_setrange() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.set("msg", b"Hello World", None).unwrap();

    // GETRANGE
    assert_eq!(db.getrange("msg", 0, 4).unwrap(), b"Hello".to_vec());
    assert_eq!(db.getrange("msg", -5, -1).unwrap(), b"World".to_vec());

    // SETRANGE
    assert_eq!(db.setrange("msg", 6, b"Redis").unwrap(), 11);
    assert_eq!(db.get("msg").unwrap(), Some(b"Hello Redis".to_vec()));

    cleanup_db(&path);
}

#[test]
fn test_string_wrong_type() {
    let db = Db::open_memory().unwrap();

    // Create a hash key
    db.hset("myhash", &[("field", b"value".as_slice())])
        .unwrap();

    // String operations on hash should fail with WrongType
    assert!(matches!(db.get("myhash"), Err(KvError::WrongType)));
    assert!(matches!(db.incr("myhash"), Err(KvError::WrongType)));
    assert!(matches!(db.incrby("myhash", 5), Err(KvError::WrongType)));
    assert!(matches!(
        db.incrbyfloat("myhash", 1.5),
        Err(KvError::WrongType)
    ));
    assert!(matches!(
        db.append("myhash", b"test"),
        Err(KvError::WrongType)
    ));

    // Create a list key
    db.lpush("mylist", &[b"a"]).unwrap();

    // String operations on list should fail with WrongType
    assert!(matches!(db.get("mylist"), Err(KvError::WrongType)));
    assert!(matches!(db.incr("mylist"), Err(KvError::WrongType)));
    assert!(matches!(
        db.append("mylist", b"test"),
        Err(KvError::WrongType)
    ));

    // Create a set key
    db.sadd("myset", &[b"member"]).unwrap();

    // String operations on set should fail with WrongType
    assert!(matches!(db.get("myset"), Err(KvError::WrongType)));
    assert!(matches!(db.incr("myset"), Err(KvError::WrongType)));
}

// --- Phase 14.2: Redis compatibility regression tests ---

#[test]
fn test_incrby_overflow_detection() {
    let db = Db::open_memory().unwrap();

    // Set to near i64::MAX
    db.set("key", i64::MAX.to_string().as_bytes(), None).unwrap();

    // Incrementing by 1 should overflow
    let result = db.incrby("key", 1);
    assert!(result.is_err(), "INCRBY should fail on overflow");

    // Set to near i64::MIN
    db.set("key2", i64::MIN.to_string().as_bytes(), None).unwrap();

    // Decrementing (adding -1) should overflow
    let result = db.incrby("key2", -1);
    assert!(result.is_err(), "INCRBY with negative should fail on underflow");
}

#[test]
fn test_decrby_i64_min_overflow() {
    let db = Db::open_memory().unwrap();

    // DECRBY with i64::MIN should fail because negating i64::MIN overflows
    db.set("key", b"0", None).unwrap();
    let result = db.decrby("key", i64::MIN);
    assert!(result.is_err(), "DECRBY with i64::MIN should fail on negate overflow");
}

#[test]
fn test_incrbyfloat_nan_infinity_rejection() {
    let db = Db::open_memory().unwrap();

    // Set a very large float value
    db.set("key", b"1.7976931348623157e+308", None).unwrap();

    // Adding another large number should produce infinity and be rejected
    let result = db.incrbyfloat("key", f64::MAX);
    assert!(result.is_err(), "INCRBYFLOAT should reject result producing Infinity");

    // NaN input should be rejected
    let result = db.incrbyfloat("key", f64::NAN);
    assert!(result.is_err(), "INCRBYFLOAT should reject NaN input");

    // Infinity input should be rejected
    let result = db.incrbyfloat("key", f64::INFINITY);
    assert!(result.is_err(), "INCRBYFLOAT should reject Infinity input");
}

#[test]
fn test_setrange_preserves_ttl() {
    let db = Db::open_memory().unwrap();

    // Set key with TTL
    db.set("key", b"Hello World", Some(std::time::Duration::from_secs(100))).unwrap();

    // Verify TTL exists
    let ttl_before = db.pttl("key").unwrap();
    assert!(ttl_before > 90_000, "TTL should be set before setrange");

    // SETRANGE should preserve TTL
    db.setrange("key", 6, b"Redis").unwrap();

    // Verify value was changed
    let val = db.get("key").unwrap().unwrap();
    assert_eq!(val, b"Hello Redis");

    // Verify TTL is preserved
    let ttl_after = db.pttl("key").unwrap();
    assert!(ttl_after > 90_000, "TTL should be preserved after setrange, got {}", ttl_after);
}

#[test]
fn test_getex_rejects_nonpositive_ex() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // EX 0 should be rejected
    let result = db.getex("key", Some(GetExOption::Ex(0)));
    assert!(result.is_err(), "GETEX with EX 0 should fail");

    // EX negative should be rejected
    let result = db.getex("key", Some(GetExOption::Ex(-1)));
    assert!(result.is_err(), "GETEX with negative EX should fail");

    // PX 0 should be rejected
    let result = db.getex("key", Some(GetExOption::Px(0)));
    assert!(result.is_err(), "GETEX with PX 0 should fail");

    // PX negative should be rejected
    let result = db.getex("key", Some(GetExOption::Px(-1)));
    assert!(result.is_err(), "GETEX with negative PX should fail");
}

// --- Phase 14.5: APPEND atomicity regression test ---
#[test]
fn test_append_atomicity_no_lock_gap() {
    let db = Db::open_memory().unwrap();

    // APPEND to non-existent key should work atomically
    let len = db.append("newkey", b"hello").unwrap();
    assert_eq!(len, 5);
    assert_eq!(db.get("newkey").unwrap(), Some(b"hello".to_vec()));

    // APPEND to existing key
    let len = db.append("newkey", b" world").unwrap();
    assert_eq!(len, 11);
    assert_eq!(db.get("newkey").unwrap(), Some(b"hello world".to_vec()));
}

