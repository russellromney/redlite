//! Property-based tests for core redlite operations
//!
//! These tests use randomly generated inputs to find edge cases and bugs
//! that might not be caught by hand-written tests.

use proptest::prelude::*;
use redlite::Db;
use std::time::Duration;

/// Test that SET/GET roundtrip works with ANY key and value
#[test]
fn prop_set_get_roundtrip() {
    proptest!(|(
        key in "\\PC*",  // Any UTF-8 string (excluding control characters)
        value in prop::collection::vec(any::<u8>(), 0..10000)  // Any bytes, 0-10KB
    )| {
        let db = Db::open_memory().unwrap();
        db.set(&key, &value, None).unwrap();
        let retrieved = db.get(&key).unwrap();
        prop_assert_eq!(retrieved, Some(value));
    });
}

/// Test that expired keys never come back
#[test]
fn prop_expired_keys_stay_dead() {
    proptest!(|(
        key in "\\PC+",  // Non-empty string
        ttl_ms in 1i64..100i64,
    )| {
        let db = Db::open_memory().unwrap();
        db.set(&key, b"value", Some(Duration::from_millis(ttl_ms as u64))).unwrap();

        // Wait for expiry
        std::thread::sleep(Duration::from_millis((ttl_ms + 50) as u64));

        // Key should be gone
        prop_assert_eq!(db.get(&key).unwrap(), None);

        // New set should work
        db.set(&key, b"new", None).unwrap();
        prop_assert_eq!(db.get(&key).unwrap(), Some(b"new".to_vec()));
    });
}

/// Test that empty keys and values work correctly
#[test]
fn prop_empty_key_value_handling() {
    proptest!(|(
        value in prop::collection::vec(any::<u8>(), 0..100)
    )| {
        let db = Db::open_memory().unwrap();

        // Empty key should work
        db.set("", &value, None).unwrap();
        prop_assert_eq!(db.get("").unwrap(), Some(value.clone()));

        // Empty value should work
        db.set("key", b"", None).unwrap();
        prop_assert_eq!(db.get("key").unwrap(), Some(vec![]));

        // Both empty should work
        db.set("", b"", None).unwrap();
        prop_assert_eq!(db.get("").unwrap(), Some(vec![]));
    });
}

/// Test that TTL overflow doesn't cause panics or corruption
#[test]
fn prop_ttl_edge_cases() {
    proptest!(|(
        key in "\\PC+",
        ttl_ms in 0i64..i64::MAX / 2  // Avoid overflow
    )| {
        let db = Db::open_memory().unwrap();

        // Very large TTL should not panic
        let result = db.set(&key, b"value", Some(Duration::from_millis(ttl_ms as u64)));
        prop_assert!(result.is_ok());

        // Key should be retrievable
        prop_assert_eq!(db.get(&key).unwrap(), Some(b"value".to_vec()));
    });
}

/// Test that MGET handles mixed existing/non-existing keys correctly
#[test]
fn prop_mget_mixed_keys() {
    proptest!(|(
        existing_keys in prop::collection::vec("\\PC+", 1..10),
        non_existing_keys in prop::collection::vec("\\PC+", 1..10),
    )| {
        let db = Db::open_memory().unwrap();

        // Filter out non-existing keys that collide with existing keys
        let existing_set: std::collections::HashSet<&str> = existing_keys.iter().map(|s| s.as_str()).collect();
        let non_existing_keys: Vec<_> = non_existing_keys.iter()
            .filter(|k| !existing_set.contains(k.as_str()))
            .cloned()
            .collect();

        // Set existing keys
        for key in &existing_keys {
            db.set(key, key.as_bytes(), None).unwrap();
        }

        // Mix existing and non-existing keys
        let mut mixed_keys: Vec<_> = existing_keys.iter().map(|s| s.as_str()).collect();
        mixed_keys.extend(non_existing_keys.iter().map(|s| s.as_str()));

        let results = db.mget(&mixed_keys);

        // Check existing keys are returned
        for (i, key) in existing_keys.iter().enumerate() {
            prop_assert_eq!(&results[i], &Some(key.as_bytes().to_vec()));
        }

        // Check non-existing keys return None
        for i in existing_keys.len()..mixed_keys.len() {
            prop_assert_eq!(&results[i], &None);
        }
    });
}

/// Test that DEL works with any combination of keys
#[test]
fn prop_del_any_keys() {
    proptest!(|(
        keys_to_set in prop::collection::vec("\\PC+", 1..20),
        keys_to_del in prop::collection::vec("\\PC+", 1..20),
    )| {
        let db = Db::open_memory().unwrap();

        // Set keys
        for key in &keys_to_set {
            db.set(key, b"value", None).unwrap();
        }

        // Delete keys (may or may not exist)
        let del_refs: Vec<_> = keys_to_del.iter().map(|s| s.as_str()).collect();
        let deleted = db.del(&del_refs).unwrap();

        // Deleted count should match keys that existed
        let expected_deleted = keys_to_del.iter()
            .filter(|k| keys_to_set.contains(k))
            .count() as i64;
        prop_assert_eq!(deleted, expected_deleted);

        // Deleted keys should not exist
        for key in &keys_to_del {
            if keys_to_set.contains(key) {
                prop_assert_eq!(db.get(key).unwrap(), None);
            }
        }
    });
}

/// Test that database integrity is maintained after random operations
#[test]
fn prop_integrity_after_operations() {
    proptest!(|(
        operations in prop::collection::vec(
            (0..3u8, "\\PC+", prop::collection::vec(any::<u8>(), 0..100)),
            10..50
        )
    )| {
        let db = Db::open_memory().unwrap();

        // Perform random operations
        for (op_type, key, value) in operations {
            match op_type {
                0 => { let _ = db.set(&key, &value, None); }
                1 => { let _ = db.get(&key); }
                2 => { let _ = db.del(&[key.as_str()]); }
                _ => unreachable!(),
            }
        }

        // Verify database integrity
        let errors = db.verify_integrity().unwrap();
        prop_assert!(errors.is_empty(), "Integrity errors: {:?}", errors);
    });
}
