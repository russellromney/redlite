use crate::db::*;
use crate::types::ListDirection;

#[test]
fn test_open_memory() {
    let db = Db::open_memory().unwrap();
    assert_eq!(db.current_db(), 0);
}

#[test]
fn test_set_get() {
    let db = Db::open_memory().unwrap();

    db.set("foo", b"bar", None).unwrap();
    let value = db.get("foo").unwrap();
    assert_eq!(value, Some(b"bar".to_vec()));
}

#[test]
fn test_get_nonexistent() {
    let db = Db::open_memory().unwrap();
    let value = db.get("nonexistent").unwrap();
    assert_eq!(value, None);
}

#[test]
fn test_set_overwrite() {
    let db = Db::open_memory().unwrap();

    db.set("key", b"value1", None).unwrap();
    db.set("key", b"value2", None).unwrap();

    let value = db.get("key").unwrap();
    assert_eq!(value, Some(b"value2".to_vec()));
}

#[test]
fn test_del() {
    let db = Db::open_memory().unwrap();

    db.set("key", b"value", None).unwrap();
    let count = db.del(&["key"]).unwrap();
    assert_eq!(count, 1);

    let value = db.get("key").unwrap();
    assert_eq!(value, None);
}

#[test]
fn test_del_multiple() {
    let db = Db::open_memory().unwrap();

    db.set("k1", b"v1", None).unwrap();
    db.set("k2", b"v2", None).unwrap();
    db.set("k3", b"v3", None).unwrap();

    let count = db.del(&["k1", "k2", "k4"]).unwrap();
    assert_eq!(count, 2); // k1 and k2 deleted, k4 doesn't exist

    assert_eq!(db.get("k1").unwrap(), None);
    assert_eq!(db.get("k2").unwrap(), None);
    assert_eq!(db.get("k3").unwrap(), Some(b"v3".to_vec()));
}

#[test]
fn test_set_nx() {
    let db = Db::open_memory().unwrap();

    let (set1, _) = db.set_opts("key", b"v1", SetOptions::new().nx()).unwrap();
    assert!(set1);

    let (set2, _) = db.set_opts("key", b"v2", SetOptions::new().nx()).unwrap();
    assert!(!set2);

    assert_eq!(db.get("key").unwrap(), Some(b"v1".to_vec()));
}

#[test]
fn test_set_xx() {
    let db = Db::open_memory().unwrap();

    let (set1, _) = db.set_opts("key", b"v1", SetOptions::new().xx()).unwrap();
    assert!(!set1);

    db.set("key", b"v1", None).unwrap();

    let (set2, _) = db.set_opts("key", b"v2", SetOptions::new().xx()).unwrap();
    assert!(set2);

    assert_eq!(db.get("key").unwrap(), Some(b"v2".to_vec()));
}

#[test]
fn test_expiration() {
    let db = Db::open_memory().unwrap();

    db.set("key", b"value", Some(Duration::from_millis(50)))
        .unwrap();

    assert!(db.get("key").unwrap().is_some());

    std::thread::sleep(Duration::from_millis(100));

    assert!(db.get("key").unwrap().is_none());
}

#[test]
fn test_select_db() {
    let mut db = Db::open_memory().unwrap();

    db.set("key", b"value", None).unwrap();

    db.select(1).unwrap();
    assert_eq!(db.get("key").unwrap(), None);

    db.select(0).unwrap();
    assert_eq!(db.get("key").unwrap(), Some(b"value".to_vec()));
}

#[test]
fn test_binary_data() {
    let db = Db::open_memory().unwrap();

    let binary_data = vec![0u8, 1, 2, 255, 254, 253];
    db.set("binary", &binary_data, None).unwrap();

    assert_eq!(db.get("binary").unwrap(), Some(binary_data));
}

// --- Disk-based tests ---

pub fn temp_db_path() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("/tmp/redlite_test_{}.db", timestamp)
}

pub fn cleanup_db(path: &str) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(format!("{}-wal", path));
    let _ = std::fs::remove_file(format!("{}-shm", path));
}

#[test]
fn test_disk_open_and_persist() {
    let path = temp_db_path();

    // Create database and set a value
    {
        let db = Db::open(&path).unwrap();
        db.set("persistent_key", b"persistent_value", None).unwrap();
    }

    // Reopen and verify data persisted
    {
        let db = Db::open(&path).unwrap();
        let value = db.get("persistent_key").unwrap();
        assert_eq!(value, Some(b"persistent_value".to_vec()));
    }

    cleanup_db(&path);
}

#[test]
fn test_disk_set_get() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.set("foo", b"bar", None).unwrap();
    let value = db.get("foo").unwrap();
    assert_eq!(value, Some(b"bar".to_vec()));

    cleanup_db(&path);
}

#[test]
fn test_disk_multiple_keys() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.set("key1", b"value1", None).unwrap();
    db.set("key2", b"value2", None).unwrap();
    db.set("key3", b"value3", None).unwrap();

    assert_eq!(db.get("key1").unwrap(), Some(b"value1".to_vec()));
    assert_eq!(db.get("key2").unwrap(), Some(b"value2".to_vec()));
    assert_eq!(db.get("key3").unwrap(), Some(b"value3".to_vec()));

    cleanup_db(&path);
}

#[test]
fn test_disk_expiration() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.set("key", b"value", Some(Duration::from_millis(50)))
        .unwrap();

    assert!(db.get("key").unwrap().is_some());

    std::thread::sleep(Duration::from_millis(100));

    assert!(db.get("key").unwrap().is_none());

    cleanup_db(&path);
}

#[test]
fn test_disk_del() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.set("key", b"value", None).unwrap();
    assert_eq!(db.del(&["key"]).unwrap(), 1);
    assert_eq!(db.get("key").unwrap(), None);

    cleanup_db(&path);
}

#[test]
fn test_disk_binary_data() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    let binary_data = vec![0u8, 1, 2, 255, 254, 253];
    db.set("binary", &binary_data, None).unwrap();
    assert_eq!(db.get("binary").unwrap(), Some(binary_data));

    cleanup_db(&path);
}

#[test]
fn test_disk_select_db() {
    let path = temp_db_path();
    let mut db = Db::open(&path).unwrap();

    db.set("key", b"value", None).unwrap();

    db.select(1).unwrap();
    assert_eq!(db.get("key").unwrap(), None);

    db.select(0).unwrap();
    assert_eq!(db.get("key").unwrap(), Some(b"value".to_vec()));

    cleanup_db(&path);
}

