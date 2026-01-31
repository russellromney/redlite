//! Comprehensive tests for Bloom Filter commands (BF.*)
//!
//! Tests cover:
//! - BF.RESERVE: creation with various params, NONSCALING, EXPANSION
//! - BF.ADD / BF.MADD: adding items, auto-creation, non-scaling errors
//! - BF.EXISTS / BF.MEXISTS: membership checks, non-existing keys
//! - BF.CARD: cardinality tracking
//! - BF.INFO: metadata inspection
//! - Integration: workflows, scaling, false positive rates, serialization round-trips

use redlite::Db;
use tempfile::TempDir;

fn create_test_db() -> (Db, TempDir) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("test.db");
    let db = Db::open(path.to_str().unwrap()).unwrap();
    (db, dir)
}

// ============================================================
// BF.RESERVE Tests
// ============================================================

mod bf_reserve {
    use super::*;

    #[test]
    fn creates_filter_with_default_expansion() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 1000, None, false).unwrap();

        let info = db.bf_info("bf").unwrap().unwrap();
        assert_eq!(info.expansion, 2);
        assert!(info.capacity >= 1000);
    }

    #[test]
    fn creates_filter_with_custom_expansion() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 1000, Some(4), false).unwrap();

        let info = db.bf_info("bf").unwrap().unwrap();
        assert_eq!(info.expansion, 4);
    }

    #[test]
    fn creates_nonscaling_filter() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 100, None, true).unwrap();

        // Fill to capacity - use more iterations than capacity since bloom filter
        // false positives may cause some adds to return Ok(false) without
        // incrementing the internal counter
        let mut error_seen = false;
        for i in 0..300 {
            match db.bf_add("bf", format!("fill{}", i).as_bytes()) {
                Ok(_) => {}
                Err(_) => {
                    error_seen = true;
                    break;
                }
            }
        }
        assert!(error_seen, "Non-scaling filter should reject new items when full");

        // Existing items should still return Ok(false)
        let result = db.bf_add("bf", b"fill0").unwrap();
        assert!(!result);

        let info = db.bf_info("bf").unwrap().unwrap();
        assert_eq!(info.num_filters, 1);
        assert_eq!(info.items_added, 100);
    }

    #[test]
    fn creates_filter_with_various_error_rates() {
        let (db, _dir) = create_test_db();

        db.bf_reserve("bf_low", 0.001, 1000, None, false).unwrap();
        db.bf_reserve("bf_high", 0.1, 1000, None, false).unwrap();

        let low = db.bf_info("bf_low").unwrap().unwrap();
        let high = db.bf_info("bf_high").unwrap().unwrap();

        // Lower error rate requires more bits
        assert!(low.size > high.size);
    }

    #[test]
    fn fails_when_key_already_exists() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 1000, None, false).unwrap();

        let result = db.bf_reserve("bf", 0.01, 1000, None, false);
        assert!(result.is_err());
    }

    #[test]
    fn fails_with_invalid_error_rate() {
        let (db, _dir) = create_test_db();

        assert!(db.bf_reserve("bf1", 0.0, 1000, None, false).is_err());
        assert!(db.bf_reserve("bf2", 1.0, 1000, None, false).is_err());
        assert!(db.bf_reserve("bf3", -0.5, 1000, None, false).is_err());
    }

    #[test]
    fn fails_with_invalid_capacity() {
        let (db, _dir) = create_test_db();

        assert!(db.bf_reserve("bf1", 0.01, 0, None, false).is_err());
        assert!(db.bf_reserve("bf2", 0.01, -1, None, false).is_err());
    }

    #[test]
    fn handles_minimum_capacity() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 1, None, false).unwrap();

        let info = db.bf_info("bf").unwrap().unwrap();
        assert!(info.capacity >= 1);
    }

    #[test]
    fn handles_large_capacity() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 1_000_000, None, false).unwrap();

        let info = db.bf_info("bf").unwrap().unwrap();
        assert!(info.capacity >= 1_000_000);
    }

    #[test]
    fn handles_expansion_of_one() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 10, Some(1), false).unwrap();

        let info = db.bf_info("bf").unwrap().unwrap();
        assert_eq!(info.expansion, 1);
    }
}

// ============================================================
// BF.ADD Tests
// ============================================================

mod bf_add {
    use super::*;

    #[test]
    fn adds_new_item_returns_true() {
        let (db, _dir) = create_test_db();
        assert!(db.bf_add("bf", b"hello").unwrap());
    }

    #[test]
    fn adds_existing_item_returns_false() {
        let (db, _dir) = create_test_db();
        db.bf_add("bf", b"hello").unwrap();
        assert!(!db.bf_add("bf", b"hello").unwrap());
    }

    #[test]
    fn auto_creates_filter_with_defaults() {
        let (db, _dir) = create_test_db();
        db.bf_add("bf", b"item").unwrap();

        let info = db.bf_info("bf").unwrap().unwrap();
        assert!(info.capacity > 0);
        assert_eq!(info.items_added, 1);
    }

    #[test]
    fn adds_to_reserved_filter() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.001, 10000, None, false).unwrap();

        assert!(db.bf_add("bf", b"item").unwrap());

        let info = db.bf_info("bf").unwrap().unwrap();
        assert_eq!(info.items_added, 1);
    }

    #[test]
    fn adds_multiple_different_items() {
        let (db, _dir) = create_test_db();
        for i in 0..100 {
            assert!(db.bf_add("bf", format!("item{}", i).as_bytes()).unwrap());
        }
        assert_eq!(db.bf_card("bf").unwrap(), 100);
    }

    #[test]
    fn handles_empty_item() {
        let (db, _dir) = create_test_db();
        assert!(db.bf_add("bf", b"").unwrap());
        assert!(db.bf_exists("bf", b"").unwrap());
    }

    #[test]
    fn handles_binary_data() {
        let (db, _dir) = create_test_db();
        let binary_data: Vec<u8> = (0..255).collect();
        assert!(db.bf_add("bf", &binary_data).unwrap());
        assert!(db.bf_exists("bf", &binary_data).unwrap());
    }

    #[test]
    fn handles_very_long_item() {
        let (db, _dir) = create_test_db();
        let long_item = vec![b'x'; 10000];
        assert!(db.bf_add("bf", &long_item).unwrap());
        assert!(db.bf_exists("bf", &long_item).unwrap());
    }

    #[test]
    fn handles_unicode_item() {
        let (db, _dir) = create_test_db();
        let unicode = "Hello, \u{4e16}\u{754c}! \u{1f600}".as_bytes();
        assert!(db.bf_add("bf", unicode).unwrap());
        assert!(db.bf_exists("bf", unicode).unwrap());
    }

    #[test]
    fn triggers_scaling_when_capacity_exceeded() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 10, Some(2), false).unwrap();

        for i in 0..50 {
            db.bf_add("bf", format!("item{}", i).as_bytes()).unwrap();
        }

        let info = db.bf_info("bf").unwrap().unwrap();
        assert!(info.num_filters > 1, "Filter should have scaled");
    }

    #[test]
    fn nonscaling_rejects_new_items_when_full() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 10, None, true).unwrap();

        for i in 0..10 {
            db.bf_add("bf", format!("item{}", i).as_bytes()).unwrap();
        }

        // New item should fail
        let result = db.bf_add("bf", b"overflow");
        assert!(result.is_err());

        // Existing item should still work
        assert!(!db.bf_add("bf", b"item0").unwrap());
    }

    #[test]
    fn nonscaling_madd_fails_on_overflow() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 5, None, true).unwrap();

        // Fill it
        for i in 0..5 {
            db.bf_add("bf", format!("item{}", i).as_bytes()).unwrap();
        }

        // MADD with new items should return per-item overflow errors
        let results = db.bf_madd("bf", &[b"new1", b"new2"]).unwrap();
        assert!(results.iter().any(|r| r.is_none()), "overflow items should be None");
    }
}

// ============================================================
// BF.MADD Tests
// ============================================================

mod bf_madd {
    use super::*;

    #[test]
    fn adds_multiple_new_items() {
        let (db, _dir) = create_test_db();
        let results = db.bf_madd("bf", &[b"a", b"b", b"c"]).unwrap();
        assert_eq!(results, vec![Some(true), Some(true), Some(true)]);
    }

    #[test]
    fn returns_false_for_existing_items() {
        let (db, _dir) = create_test_db();
        db.bf_add("bf", b"a").unwrap();

        let results = db.bf_madd("bf", &[b"a", b"b", b"a"]).unwrap();
        assert_eq!(results, vec![Some(false), Some(true), Some(false)]);
    }

    #[test]
    fn auto_creates_filter_for_multiple_items() {
        let (db, _dir) = create_test_db();
        db.bf_madd("bf", &[b"x", b"y", b"z"]).unwrap();

        let info = db.bf_info("bf").unwrap().unwrap();
        assert_eq!(info.items_added, 3);
    }

    #[test]
    fn handles_large_batch() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 1000, None, false).unwrap();

        let items: Vec<Vec<u8>> = (0..1000).map(|i| format!("item{}", i).into_bytes()).collect();
        let item_refs: Vec<&[u8]> = items.iter().map(|v| v.as_slice()).collect();

        let results = db.bf_madd("bf", &item_refs).unwrap();
        assert_eq!(results.len(), 1000);
        let new_count = results.iter().filter(|r| **r == Some(true)).count();
        assert!(new_count >= 990, "Expected most items new, got {}", new_count);
    }

    #[test]
    fn handles_empty_item_list() {
        let (db, _dir) = create_test_db();
        let empty: Vec<&[u8]> = vec![];
        let results = db.bf_madd("bf", &empty).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn handles_single_item() {
        let (db, _dir) = create_test_db();
        let results = db.bf_madd("bf", &[b"single"]).unwrap();
        assert_eq!(results, vec![Some(true)]);
    }

    #[test]
    fn handles_duplicate_items_in_batch() {
        let (db, _dir) = create_test_db();
        let results = db.bf_madd("bf", &[b"dup", b"dup", b"dup"]).unwrap();
        assert_eq!(results[0], Some(true)); // First is new
        assert_eq!(results[1], Some(false)); // Already added in same batch
        assert_eq!(results[2], Some(false));
    }
}

// ============================================================
// BF.EXISTS Tests
// ============================================================

mod bf_exists {
    use super::*;

    #[test]
    fn returns_true_for_existing_item() {
        let (db, _dir) = create_test_db();
        db.bf_add("bf", b"hello").unwrap();
        assert!(db.bf_exists("bf", b"hello").unwrap());
    }

    #[test]
    fn returns_false_for_non_existing_item() {
        let (db, _dir) = create_test_db();
        db.bf_add("bf", b"hello").unwrap();
        assert!(!db.bf_exists("bf", b"world").unwrap());
    }

    #[test]
    fn returns_false_for_non_existing_key() {
        let (db, _dir) = create_test_db();
        assert!(!db.bf_exists("nokey", b"item").unwrap());
    }

    #[test]
    fn handles_empty_item() {
        let (db, _dir) = create_test_db();
        db.bf_add("bf", b"").unwrap();
        assert!(db.bf_exists("bf", b"").unwrap());
        assert!(!db.bf_exists("bf", b"notempty").unwrap());
    }

    #[test]
    fn handles_check_after_many_adds() {
        let (db, _dir) = create_test_db();

        for i in 0..1000 {
            db.bf_add("bf", format!("item{}", i).as_bytes()).unwrap();
        }

        assert!(db.bf_exists("bf", b"item0").unwrap());
        assert!(db.bf_exists("bf", b"item500").unwrap());
        assert!(db.bf_exists("bf", b"item999").unwrap());

        // Check non-existing items (most should be false)
        let mut false_count = 0;
        for i in 1000..1100 {
            if !db.bf_exists("bf", format!("item{}", i).as_bytes()).unwrap() {
                false_count += 1;
            }
        }
        assert!(false_count > 50, "Too many false positives: {} out of 100", 100 - false_count);
    }
}

// ============================================================
// BF.MEXISTS Tests
// ============================================================

mod bf_mexists {
    use super::*;

    #[test]
    fn returns_results_for_mixed_items() {
        let (db, _dir) = create_test_db();
        db.bf_madd("bf", &[b"a", b"b", b"c"]).unwrap();

        let results = db.bf_mexists("bf", &[b"a", b"x", b"c", b"y"]).unwrap();
        assert_eq!(results, vec![true, false, true, false]);
    }

    #[test]
    fn returns_all_true_for_existing_items() {
        let (db, _dir) = create_test_db();
        db.bf_madd("bf", &[b"1", b"2", b"3"]).unwrap();

        let results = db.bf_mexists("bf", &[b"1", b"2", b"3"]).unwrap();
        assert_eq!(results, vec![true, true, true]);
    }

    #[test]
    fn returns_all_false_for_non_existing_key() {
        let (db, _dir) = create_test_db();
        let results = db.bf_mexists("nokey", &[b"a", b"b"]).unwrap();
        assert_eq!(results, vec![false, false]);
    }

    #[test]
    fn handles_empty_item_list() {
        let (db, _dir) = create_test_db();
        db.bf_add("bf", b"item").unwrap();

        let empty: Vec<&[u8]> = vec![];
        let results = db.bf_mexists("bf", &empty).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn handles_large_batch_check() {
        let (db, _dir) = create_test_db();

        for i in 0..500 {
            db.bf_add("bf", format!("item{}", i).as_bytes()).unwrap();
        }

        let items: Vec<Vec<u8>> = (0..1000).map(|i| format!("item{}", i).into_bytes()).collect();
        let item_refs: Vec<&[u8]> = items.iter().map(|v| v.as_slice()).collect();

        let results = db.bf_mexists("bf", &item_refs).unwrap();

        // First 500 should be true
        for i in 0..500 {
            assert!(results[i], "Item {} should exist", i);
        }

        // Most of 500-999 should be false
        let false_count = results[500..].iter().filter(|&&r| !r).count();
        assert!(false_count > 400, "Too many false positives in non-existing items");
    }
}

// ============================================================
// BF.CARD Tests
// ============================================================

mod bf_card {
    use super::*;

    #[test]
    fn returns_correct_count_after_adds() {
        let (db, _dir) = create_test_db();

        db.bf_add("bf", b"a").unwrap();
        assert_eq!(db.bf_card("bf").unwrap(), 1);

        db.bf_add("bf", b"b").unwrap();
        assert_eq!(db.bf_card("bf").unwrap(), 2);

        db.bf_add("bf", b"c").unwrap();
        assert_eq!(db.bf_card("bf").unwrap(), 3);
    }

    #[test]
    fn does_not_increment_for_duplicate_adds() {
        let (db, _dir) = create_test_db();

        db.bf_add("bf", b"item").unwrap();
        db.bf_add("bf", b"item").unwrap();
        db.bf_add("bf", b"item").unwrap();

        assert_eq!(db.bf_card("bf").unwrap(), 1);
    }

    #[test]
    fn counts_items_from_madd() {
        let (db, _dir) = create_test_db();
        db.bf_madd("bf", &[b"a", b"b", b"c", b"d", b"e"]).unwrap();
        assert_eq!(db.bf_card("bf").unwrap(), 5);
    }

    #[test]
    fn returns_zero_for_non_existing_key() {
        let (db, _dir) = create_test_db();
        assert_eq!(db.bf_card("nokey").unwrap(), 0);
    }

    #[test]
    fn returns_zero_for_reserved_but_empty_filter() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 1000, None, false).unwrap();
        assert_eq!(db.bf_card("bf").unwrap(), 0);
    }

    #[test]
    fn handles_large_item_count() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 10000, None, false).unwrap();

        for i in 0..5000 {
            db.bf_add("bf", format!("item{}", i).as_bytes()).unwrap();
        }

        let card = db.bf_card("bf").unwrap();
        assert!(card >= 4900 && card <= 5000, "Card was {}", card);
    }
}

// ============================================================
// BF.INFO Tests
// ============================================================

mod bf_info {
    use super::*;

    #[test]
    fn returns_info_for_reserved_filter() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.001, 10000, Some(4), false).unwrap();

        let info = db.bf_info("bf").unwrap().unwrap();
        assert!(info.capacity >= 10000);
        assert_eq!(info.expansion, 4);
        assert_eq!(info.items_added, 0);
        assert_eq!(info.num_filters, 1);
        assert!(info.size > 0);
    }

    #[test]
    fn updates_info_after_adds() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 100, None, false).unwrap();

        for i in 0..50 {
            db.bf_add("bf", format!("item{}", i).as_bytes()).unwrap();
        }

        let info = db.bf_info("bf").unwrap().unwrap();
        assert_eq!(info.items_added, 50);
    }

    #[test]
    fn shows_multiple_filters_after_scaling() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 10, Some(2), false).unwrap();

        for i in 0..100 {
            db.bf_add("bf", format!("item{}", i).as_bytes()).unwrap();
        }

        let info = db.bf_info("bf").unwrap().unwrap();
        assert!(info.num_filters > 1, "Expected multiple sub-filters, got {}", info.num_filters);
    }

    #[test]
    fn returns_none_for_non_existing_key() {
        let (db, _dir) = create_test_db();
        assert!(db.bf_info("nokey").unwrap().is_none());
    }

    #[test]
    fn returns_info_for_auto_created_filter() {
        let (db, _dir) = create_test_db();
        db.bf_add("bf", b"item").unwrap();

        let info = db.bf_info("bf").unwrap().unwrap();
        assert!(info.capacity > 0);
        assert_eq!(info.items_added, 1);
    }

    #[test]
    fn size_increases_with_capacity() {
        let (db, _dir) = create_test_db();

        db.bf_reserve("small", 0.01, 100, None, false).unwrap();
        db.bf_reserve("large", 0.01, 10000, None, false).unwrap();

        let small = db.bf_info("small").unwrap().unwrap();
        let large = db.bf_info("large").unwrap().unwrap();
        assert!(large.size > small.size);
    }

    #[test]
    fn size_increases_with_lower_error_rate() {
        let (db, _dir) = create_test_db();

        db.bf_reserve("high_err", 0.1, 1000, None, false).unwrap();
        db.bf_reserve("low_err", 0.001, 1000, None, false).unwrap();

        let high = db.bf_info("high_err").unwrap().unwrap();
        let low = db.bf_info("low_err").unwrap().unwrap();
        assert!(low.size > high.size);
    }
}

// ============================================================
// Integration Tests
// ============================================================

mod integration {
    use super::*;

    #[test]
    fn complete_bloom_filter_workflow() {
        let (db, _dir) = create_test_db();

        // Reserve
        db.bf_reserve("users", 0.01, 10000, Some(2), false).unwrap();

        // Add
        let users = ["alice", "bob", "charlie", "diana"];
        for user in &users {
            db.bf_add("users", user.as_bytes()).unwrap();
        }

        // Check membership
        for user in &users {
            assert!(db.bf_exists("users", user.as_bytes()).unwrap());
        }
        assert!(!db.bf_exists("users", b"unknown").unwrap());

        // Verify info
        let info = db.bf_info("users").unwrap().unwrap();
        assert_eq!(info.items_added, 4);
    }

    #[test]
    fn bloom_filter_survives_many_operations() {
        let (db, _dir) = create_test_db();

        // Add many items (triggers scaling)
        for i in 0..5000 {
            db.bf_add("stress", format!("key{}", i).as_bytes()).unwrap();
        }

        // Verify all exist
        for i in 0..5000 {
            assert!(
                db.bf_exists("stress", format!("key{}", i).as_bytes()).unwrap(),
                "key{} should exist", i
            );
        }

        let card = db.bf_card("stress").unwrap();
        assert!(card >= 4500, "Expected ~5000, got {}", card);

        let info = db.bf_info("stress").unwrap().unwrap();
        assert!(info.num_filters >= 1);
    }

    #[test]
    fn false_positive_rate_is_reasonable() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("fpr", 0.01, 10000, None, false).unwrap();

        // Add 5000 items
        for i in 0..5000 {
            db.bf_add("fpr", format!("exists{}", i).as_bytes()).unwrap();
        }

        // Check 5000 items that were NOT added
        let mut false_positives = 0;
        for i in 0..5000 {
            if db.bf_exists("fpr", format!("notexists{}", i).as_bytes()).unwrap() {
                false_positives += 1;
            }
        }

        let fpr = false_positives as f64 / 5000.0;
        assert!(fpr < 0.03, "False positive rate {} is too high (expected < 3%)", fpr);
    }

    #[test]
    fn scaling_produces_multiple_sub_filters() {
        let (db, _dir) = create_test_db();
        db.bf_reserve("bf", 0.01, 10, Some(2), false).unwrap();

        // Add enough items to force several scalings
        for i in 0..200 {
            db.bf_add("bf", format!("item{}", i).as_bytes()).unwrap();
        }

        let info = db.bf_info("bf").unwrap().unwrap();
        assert!(info.num_filters >= 3, "Expected >= 3 sub-filters, got {}", info.num_filters);

        // All items should still be found
        for i in 0..200 {
            assert!(
                db.bf_exists("bf", format!("item{}", i).as_bytes()).unwrap(),
                "item{} should exist after scaling", i
            );
        }
    }

    #[test]
    fn separate_keys_are_independent() {
        let (db, _dir) = create_test_db();

        db.bf_add("bf1", b"item_a").unwrap();
        db.bf_add("bf2", b"item_b").unwrap();

        assert!(db.bf_exists("bf1", b"item_a").unwrap());
        assert!(!db.bf_exists("bf1", b"item_b").unwrap());
        assert!(!db.bf_exists("bf2", b"item_a").unwrap());
        assert!(db.bf_exists("bf2", b"item_b").unwrap());
    }

    #[test]
    fn data_persists_across_operations() {
        let (db, _dir) = create_test_db();

        // Add items in stages
        db.bf_add("bf", b"item1").unwrap();
        assert_eq!(db.bf_card("bf").unwrap(), 1);

        db.bf_madd("bf", &[b"item2", b"item3"]).unwrap();
        assert_eq!(db.bf_card("bf").unwrap(), 3);

        // All items should still exist
        assert!(db.bf_exists("bf", b"item1").unwrap());
        assert!(db.bf_exists("bf", b"item2").unwrap());
        assert!(db.bf_exists("bf", b"item3").unwrap());
    }

    #[test]
    fn nonscaling_vs_scaling_behavior() {
        let (db, _dir) = create_test_db();

        db.bf_reserve("scaling", 0.01, 10, Some(2), false).unwrap();
        db.bf_reserve("nonscaling", 0.01, 10, None, true).unwrap();

        // Fill both
        for i in 0..10 {
            db.bf_add("scaling", format!("item{}", i).as_bytes()).unwrap();
            db.bf_add("nonscaling", format!("item{}", i).as_bytes()).unwrap();
        }

        // Scaling filter accepts more items
        db.bf_add("scaling", b"item10").unwrap();
        let scaling_info = db.bf_info("scaling").unwrap().unwrap();
        assert!(scaling_info.num_filters > 1);

        // Non-scaling filter rejects new items
        let result = db.bf_add("nonscaling", b"item10");
        assert!(result.is_err());
        let nonscaling_info = db.bf_info("nonscaling").unwrap().unwrap();
        assert_eq!(nonscaling_info.num_filters, 1);
    }
}
