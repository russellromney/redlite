use crate::db::*;
use crate::db::DbHooks;
use std::sync::Arc;
// --- JSON Object Command Tests ---

#[test]
fn test_json_objkeys_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"name":"Alice","age":30,"city":"NYC"}"#, false, false).unwrap());
    let keys = db.json_objkeys("obj", None).unwrap().unwrap();
    assert_eq!(keys.len(), 3);
    assert!(keys.contains(&"name".to_string()));
    assert!(keys.contains(&"age".to_string()));
    assert!(keys.contains(&"city".to_string()));
}

#[test]
fn test_json_objkeys_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"user":{"name":"Bob","email":"bob@test.com"}}"#, false, false).unwrap());
    let keys = db.json_objkeys("obj", Some("$.user")).unwrap().unwrap();
    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&"name".to_string()));
    assert!(keys.contains(&"email".to_string()));
}

#[test]
fn test_json_objkeys_empty_object() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{}"#, false, false).unwrap());
    let keys = db.json_objkeys("obj", None).unwrap().unwrap();
    assert!(keys.is_empty());
}

#[test]
fn test_json_objkeys_non_object() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3]"#, false, false).unwrap());
    let result = db.json_objkeys("arr", None);
    assert!(result.is_err());
}

#[test]
fn test_json_objkeys_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let keys = db.json_objkeys("nonexistent", None).unwrap();
    assert!(keys.is_none());
}

#[test]
fn test_json_objkeys_nonexistent_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1}"#, false, false).unwrap());
    let keys = db.json_objkeys("obj", Some("$.b")).unwrap();
    assert!(keys.is_none());
}

#[test]
fn test_json_objlen_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2,"c":3}"#, false, false).unwrap());
    let len = db.json_objlen("obj", None).unwrap().unwrap();
    assert_eq!(len, 3);
}

#[test]
fn test_json_objlen_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"user":{"name":"Alice","age":25}}"#, false, false).unwrap());
    let len = db.json_objlen("obj", Some("$.user")).unwrap().unwrap();
    assert_eq!(len, 2);
}

#[test]
fn test_json_objlen_empty_object() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{}"#, false, false).unwrap());
    let len = db.json_objlen("obj", None).unwrap().unwrap();
    assert_eq!(len, 0);
}

#[test]
fn test_json_objlen_non_object() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    let result = db.json_objlen("str", None);
    assert!(result.is_err());
}

#[test]
fn test_json_objlen_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let len = db.json_objlen("nonexistent", None).unwrap();
    assert!(len.is_none());
}

#[test]
fn test_json_objlen_nonexistent_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1}"#, false, false).unwrap());
    let len = db.json_objlen("obj", Some("$.b")).unwrap();
    assert!(len.is_none());
}

// Encryption tests (only run when encryption feature is enabled)
#[cfg(feature = "encryption")]
mod encryption_tests {
    use tempfile::NamedTempFile;

    #[test]
    fn test_encrypted_db_basic_operations() {
        let tmp = NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap();

        // Create encrypted database
        let db = Db::open_encrypted(path, "test-password-123").unwrap();

        // Basic operations should work
        db.set("key1", b"value1", None).unwrap();
        db.set("key2", b"value2", None).unwrap();

        assert_eq!(db.get("key1").unwrap(), Some(b"value1".to_vec()));
        assert_eq!(db.get("key2").unwrap(), Some(b"value2".to_vec()));

        drop(db);

        // Reopen with same password should work
        let db2 = Db::open_encrypted(path, "test-password-123").unwrap();
        assert_eq!(db2.get("key1").unwrap(), Some(b"value1".to_vec()));
    }

    #[test]
    fn test_encrypted_db_wrong_password() {
        let tmp = NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap();

        // Create encrypted database
        let db = Db::open_encrypted(path, "correct-password").unwrap();
        db.set("secret", b"data", None).unwrap();
        drop(db);

        // Try to open with wrong password - should fail during open
        // because the first PRAGMA after key setting tries to read encrypted data
        let result = Db::open_encrypted(path, "wrong-password");
        assert!(result.is_err(), "Opening with wrong password should fail");
    }

    #[test]
    fn test_encrypted_db_data_types() {
        let tmp = NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap();

        let db = Db::open_encrypted(path, "secure-key").unwrap();

        // Test strings
        db.set("str", b"hello", None).unwrap();

        // Test hashes
        db.hset("hash", &[("field1", b"value1" as &[u8]), ("field2", b"value2" as &[u8])]).unwrap();

        // Test lists
        db.rpush("list", &[b"a" as &[u8], b"b" as &[u8], b"c" as &[u8]]).unwrap();

        // Verify data
        assert_eq!(db.get("str").unwrap(), Some(b"hello".to_vec()));
        assert_eq!(db.hget("hash", "field1").unwrap(), Some(b"value1".to_vec()));
        assert_eq!(db.llen("list").unwrap(), 3);
    }
}

// DbHooks tests
mod hooks_tests {
    use crate::db::{Db, DbHooks};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct TestHooks {
        get_count: AtomicUsize,
        set_count: AtomicUsize,
        del_count: AtomicUsize,
    }

    impl TestHooks {
        fn new() -> Self {
            Self {
                get_count: AtomicUsize::new(0),
                set_count: AtomicUsize::new(0),
                del_count: AtomicUsize::new(0),
            }
        }
    }

    impl DbHooks for TestHooks {
        fn on_get(&self, _key: &str, _value: Option<&[u8]>) {
            self.get_count.fetch_add(1, Ordering::Relaxed);
        }

        fn on_set(&self, _key: &str, _value: &[u8]) {
            self.set_count.fetch_add(1, Ordering::Relaxed);
        }

        fn on_del(&self, _key: &str, _deleted: bool) {
            self.del_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn test_hooks_get_called() {
        let db = Db::open_memory().unwrap();
        let hooks = Arc::new(TestHooks::new());
        db.set_hooks(Some(hooks.clone()));

        db.set("key", b"value", None).unwrap();
        assert_eq!(hooks.set_count.load(Ordering::Relaxed), 1);

        db.get("key").unwrap();
        assert_eq!(hooks.get_count.load(Ordering::Relaxed), 1);

        db.get("nonexistent").unwrap();
        assert_eq!(hooks.get_count.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_hooks_del_called() {
        let db = Db::open_memory().unwrap();
        let hooks = Arc::new(TestHooks::new());
        db.set_hooks(Some(hooks.clone()));

        db.set("key1", b"v1", None).unwrap();
        db.set("key2", b"v2", None).unwrap();
        assert_eq!(hooks.set_count.load(Ordering::Relaxed), 2);

        db.del(&["key1", "nonexistent"]).unwrap();
        assert_eq!(hooks.del_count.load(Ordering::Relaxed), 2); // Both keys trigger hook
    }

    #[test]
    fn test_hooks_can_be_cleared() {
        let db = Db::open_memory().unwrap();
        let hooks = Arc::new(TestHooks::new());
        db.set_hooks(Some(hooks.clone()));

        db.set("key", b"value", None).unwrap();
        assert_eq!(hooks.set_count.load(Ordering::Relaxed), 1);

        // Clear hooks
        db.set_hooks(None);

        // This set should not increment the counter
        db.set("key2", b"value2", None).unwrap();
        assert_eq!(hooks.set_count.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_hooks_no_overhead_when_none() {
        let db = Db::open_memory().unwrap();
        // No hooks set - operations should work normally
        db.set("key", b"value", None).unwrap();
        let val = db.get("key").unwrap();
        assert_eq!(val, Some(b"value".to_vec()));
        db.del(&["key"]).unwrap();
        assert_eq!(db.get("key").unwrap(), None);
    }
}

// Compression tests (API verification - actual compression requires extension file)
#[cfg(feature = "compression")]
mod compression_tests {

    #[test]
    fn test_compression_api_exists() {
        // Verify the API exists and compiles
        // We can't test actual compression without the extension file
        fn _assert_api_exists() {
            // This function just verifies the signature exists
            let _: fn(&str, &str) -> Result<Db> = Db::open_with_compression;
        }
    }
}
