use crate::db::*;
use crate::types::ZMember;
use std::sync::Arc;
use std::time::Duration;

/// Helper: create an in-memory WAL-mode connection for shared mode tests.
fn make_shared_conn() -> Arc<parking_lot::Mutex<rusqlite::Connection>> {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch("PRAGMA journal_mode = WAL;").unwrap();
    conn.execute_batch("PRAGMA synchronous = NORMAL;").unwrap();
    Arc::new(parking_lot::Mutex::new(conn))
}

#[test]
fn test_from_shared_connection_basic() {
    let conn = make_shared_conn();
    let db = Db::from_shared_connection(conn, 64).unwrap();
    assert_eq!(db.current_db(), 0);
}

#[test]
fn test_shared_set_get() {
    let conn = make_shared_conn();
    let db = Db::from_shared_connection(conn, 64).unwrap();

    db.set("foo", b"bar", None).unwrap();
    let value = db.get("foo").unwrap();
    assert_eq!(value, Some(b"bar".to_vec()));
}

#[test]
fn test_shared_del() {
    let conn = make_shared_conn();
    let db = Db::from_shared_connection(conn, 64).unwrap();

    db.set("k1", b"v1", None).unwrap();
    db.set("k2", b"v2", None).unwrap();
    let count = db.del(&["k1", "k2", "k3"]).unwrap();
    assert_eq!(count, 2);
    assert_eq!(db.get("k1").unwrap(), None);
}

#[test]
fn test_shared_expire() {
    let conn = make_shared_conn();
    let db = Db::from_shared_connection(conn, 64).unwrap();

    db.set("key", b"val", Some(Duration::from_secs(60))).unwrap(); // 60 second TTL
    let ttl = db.ttl("key").unwrap();
    assert!(ttl > 0, "expected positive TTL, got {}", ttl);
}

#[test]
fn test_shared_hash_operations() {
    let conn = make_shared_conn();
    let db = Db::from_shared_connection(conn, 64).unwrap();

    db.hset("myhash", &[("f1", b"v1" as &[u8]), ("f2", b"v2")]).unwrap();
    let val = db.hget("myhash", "f1").unwrap();
    assert_eq!(val, Some(b"v1".to_vec()));

    let len = db.hlen("myhash").unwrap();
    assert_eq!(len, 2);
}

#[test]
fn test_shared_list_operations() {
    let conn = make_shared_conn();
    let db = Db::from_shared_connection(conn, 64).unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();
    let len = db.llen("mylist").unwrap();
    assert_eq!(len, 3);

    let val = db.lindex("mylist", 0).unwrap();
    assert_eq!(val, Some(b"a".to_vec()));
}

#[test]
fn test_shared_set_operations() {
    let conn = make_shared_conn();
    let db = Db::from_shared_connection(conn, 64).unwrap();

    db.sadd("myset", &[b"a", b"b", b"c"]).unwrap();
    let is_member = db.sismember("myset", b"b").unwrap();
    assert!(is_member);

    let card = db.scard("myset").unwrap();
    assert_eq!(card, 3);
}

#[test]
fn test_shared_sorted_set_operations() {
    let conn = make_shared_conn();
    let db = Db::from_shared_connection(conn, 64).unwrap();

    db.zadd("myzset", &[
        ZMember { score: 1.0, member: b"a".to_vec() },
        ZMember { score: 2.0, member: b"b".to_vec() },
        ZMember { score: 3.0, member: b"c".to_vec() },
    ]).unwrap();
    let score = db.zscore("myzset", b"b").unwrap();
    assert_eq!(score, Some(2.0));

    let card = db.zcard("myzset").unwrap();
    assert_eq!(card, 3);
}

#[test]
fn test_shared_checkpoint_is_noop() {
    let conn = make_shared_conn();
    let db = Db::from_shared_connection(conn, 64).unwrap();

    // Checkpoint should succeed (no-op) without touching the connection
    db.checkpoint().unwrap();

    // Db should still work after checkpoint no-op
    db.set("after_checkpoint", b"works", None).unwrap();
    assert_eq!(db.get("after_checkpoint").unwrap(), Some(b"works".to_vec()));
}

#[test]
fn test_shared_session_creation() {
    let conn = make_shared_conn();
    let db = Db::from_shared_connection(conn, 64).unwrap();

    db.set("key", b"value", None).unwrap();

    // Session shares the same connection
    let session = db.session();
    assert_eq!(session.get("key").unwrap(), Some(b"value".to_vec()));

    // Session can write too
    session.set("key2", b"value2", None).unwrap();
    assert_eq!(db.get("key2").unwrap(), Some(b"value2".to_vec()));
}

#[test]
fn test_shared_connection_is_actually_shared() {
    let conn = make_shared_conn();
    let conn_clone = Arc::clone(&conn);
    let db = Db::from_shared_connection(conn, 64).unwrap();

    // Write through redlite
    db.set("from_redlite", b"hello", None).unwrap();

    // Read directly through the shared connection to verify it's the same database
    let c = conn_clone.lock();
    let count: i64 = c
        .query_row(
            "SELECT COUNT(*) FROM keys WHERE key = 'from_redlite'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 1, "should find the key written by redlite in the shared connection");
}

#[test]
fn test_shared_select_database() {
    let conn = make_shared_conn();
    let db = Db::from_shared_connection(conn, 64).unwrap();

    db.set("key", b"db0", None).unwrap();

    let mut db1 = db.session();
    db1.select(1).unwrap();
    db1.set("key", b"db1", None).unwrap();

    // Different databases, same connection
    assert_eq!(db.get("key").unwrap(), Some(b"db0".to_vec()));
    assert_eq!(db1.get("key").unwrap(), Some(b"db1".to_vec()));
}
