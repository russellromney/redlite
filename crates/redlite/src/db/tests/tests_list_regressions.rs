// Regression tests for list command fixes.
// Each test targets a specific bug that was found and fixed.

use crate::db::*;
use crate::types::RetentionType;

// ============================================================
// LREM correctness (no tests existed before)
// ============================================================

#[test]
fn test_lrem_count_positive_removes_from_head() {
    let db = Db::open_memory().unwrap();
    // [a, b, a, c, a]
    db.rpush("mylist", &[b"a", b"b", b"a", b"c", b"a"]).unwrap();

    // Remove first 2 occurrences of "a" from head
    let removed = db.lrem("mylist", 2, b"a").unwrap();
    assert_eq!(removed, 2);

    // Remaining: [b, c, a]
    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"b".to_vec(), b"c".to_vec(), b"a".to_vec()]);
}

#[test]
fn test_lrem_count_negative_removes_from_tail() {
    let db = Db::open_memory().unwrap();
    // [a, b, a, c, a]
    db.rpush("mylist", &[b"a", b"b", b"a", b"c", b"a"]).unwrap();

    // Remove last 2 occurrences of "a" from tail
    let removed = db.lrem("mylist", -2, b"a").unwrap();
    assert_eq!(removed, 2);

    // Remaining: [a, b, c]
    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
}

#[test]
fn test_lrem_count_zero_removes_all() {
    let db = Db::open_memory().unwrap();
    // [a, b, a, c, a]
    db.rpush("mylist", &[b"a", b"b", b"a", b"c", b"a"]).unwrap();

    let removed = db.lrem("mylist", 0, b"a").unwrap();
    assert_eq!(removed, 3);

    // Remaining: [b, c]
    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"b".to_vec(), b"c".to_vec()]);
}

#[test]
fn test_lrem_no_match_returns_zero() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();

    let removed = db.lrem("mylist", 0, b"x").unwrap();
    assert_eq!(removed, 0);
    assert_eq!(db.llen("mylist").unwrap(), 3);
}

#[test]
fn test_lrem_nonexistent_key_returns_zero() {
    let db = Db::open_memory().unwrap();
    let removed = db.lrem("nokey", 1, b"a").unwrap();
    assert_eq!(removed, 0);
}

#[test]
fn test_lrem_empties_list_deletes_key() {
    // Regression: LREM that removes all elements must delete the key
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"a", b"a"]).unwrap();

    let removed = db.lrem("mylist", 0, b"a").unwrap();
    assert_eq!(removed, 3);

    // Key should no longer exist
    assert_eq!(db.llen("mylist").unwrap(), 0);
    assert_eq!(db.exists(&["mylist"]).unwrap(), 0);
}

#[test]
fn test_lrem_count_exceeds_matches() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"b", b"a"]).unwrap();

    // Ask to remove 10 from head, but only 2 exist
    let removed = db.lrem("mylist", 10, b"a").unwrap();
    assert_eq!(removed, 2);

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"b".to_vec()]);
}

// ============================================================
// LINSERT correctness (no tests existed before)
// ============================================================

#[test]
fn test_linsert_before() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"c"]).unwrap();

    let len = db.linsert("mylist", true, b"c", b"b").unwrap();
    assert_eq!(len, 3);

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
}

#[test]
fn test_linsert_after() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"c"]).unwrap();

    let len = db.linsert("mylist", false, b"a", b"b").unwrap();
    assert_eq!(len, 3);

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
}

#[test]
fn test_linsert_before_head() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"b", b"c"]).unwrap();

    let len = db.linsert("mylist", true, b"b", b"a").unwrap();
    assert_eq!(len, 3);

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
}

#[test]
fn test_linsert_after_tail() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"b"]).unwrap();

    let len = db.linsert("mylist", false, b"b", b"c").unwrap();
    assert_eq!(len, 3);

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
}

#[test]
fn test_linsert_pivot_not_found() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"b"]).unwrap();

    let result = db.linsert("mylist", true, b"x", b"y").unwrap();
    assert_eq!(result, -1);
}

#[test]
fn test_linsert_nonexistent_key() {
    let db = Db::open_memory().unwrap();
    let result = db.linsert("nokey", true, b"a", b"b").unwrap();
    assert_eq!(result, 0);
}

#[test]
fn test_linsert_multiple_maintains_order() {
    // Regression: after many inserts (potentially forcing rebalance),
    // element ordering must remain correct.
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"first", b"last"]).unwrap();

    // Insert 20 elements between first and last, each after the previous
    for i in 0..20u8 {
        let val = format!("mid_{:02}", i);
        let pivot = if i == 0 { b"first".to_vec() } else { format!("mid_{:02}", i - 1).into_bytes() };
        db.linsert("mylist", false, &pivot, val.as_bytes()).unwrap();
    }

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items.len(), 22);
    assert_eq!(items[0], b"first".to_vec());
    assert_eq!(items[21], b"last".to_vec());
    for i in 0..20u8 {
        let expected = format!("mid_{:02}", i);
        assert_eq!(
            items[i as usize + 1],
            expected.as_bytes().to_vec(),
            "element at index {} should be {}",
            i + 1,
            expected
        );
    }
}

// ============================================================
// LTRIM batch delete correctness
// ============================================================

#[test]
fn test_ltrim_keeps_single_element() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"b", b"c", b"d", b"e"]).unwrap();

    // Keep only index 2 (the middle element)
    db.ltrim("mylist", 2, 2).unwrap();

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"c".to_vec()]);
}

#[test]
fn test_ltrim_noop_when_keeping_all() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();

    // Keep everything (0 to -1)
    db.ltrim("mylist", 0, -1).unwrap();

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
}

#[test]
fn test_ltrim_empty_range_deletes_key() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();

    // Invalid range (start > stop) should delete everything
    db.ltrim("mylist", 5, 3).unwrap();

    assert_eq!(db.exists(&["mylist"]).unwrap(), 0);
}

#[test]
fn test_ltrim_large_list_batch_delete() {
    // Regression: batch delete via subquery must handle larger lists correctly
    let db = Db::open_memory().unwrap();

    let values: Vec<Vec<u8>> = (0..100u32).map(|i| format!("val_{:03}", i).into_bytes()).collect();
    let refs: Vec<&[u8]> = values.iter().map(|v| v.as_slice()).collect();
    db.rpush("mylist", &refs).unwrap();

    // Keep only elements 10-19 (10 elements)
    db.ltrim("mylist", 10, 19).unwrap();

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items.len(), 10);
    assert_eq!(items[0], b"val_010".to_vec());
    assert_eq!(items[9], b"val_019".to_vec());
}

// ============================================================
// History recording regressions
// Each test verifies that history is recorded for operations
// that previously did not record it.
// ============================================================

#[test]
fn test_lpop_records_history() {
    // Regression: LPOP did not record history
    let db = Db::open_memory().unwrap();
    db.history_enable_global(RetentionType::Unlimited).unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();
    db.lpop("mylist", Some(1)).unwrap();

    let history = db.history_get("mylist", None, None, None).unwrap();
    let ops: Vec<&str> = history.iter().map(|h| h.operation.as_str()).collect();
    assert!(ops.contains(&"LPOP"), "LPOP should be recorded in history, got: {:?}", ops);
}

#[test]
fn test_rpop_records_history() {
    // Regression: RPOP did not record history
    let db = Db::open_memory().unwrap();
    db.history_enable_global(RetentionType::Unlimited).unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();
    db.rpop("mylist", Some(1)).unwrap();

    let history = db.history_get("mylist", None, None, None).unwrap();
    let ops: Vec<&str> = history.iter().map(|h| h.operation.as_str()).collect();
    assert!(ops.contains(&"RPOP"), "RPOP should be recorded in history, got: {:?}", ops);
}

#[test]
fn test_lset_records_history() {
    // Regression: LSET did not record history
    let db = Db::open_memory().unwrap();
    db.history_enable_global(RetentionType::Unlimited).unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();
    db.lset("mylist", 1, b"x").unwrap();

    let history = db.history_get("mylist", None, None, None).unwrap();
    let ops: Vec<&str> = history.iter().map(|h| h.operation.as_str()).collect();
    assert!(ops.contains(&"LSET"), "LSET should be recorded in history, got: {:?}", ops);
}

#[test]
fn test_ltrim_records_history() {
    // Regression: LTRIM did not record history
    let db = Db::open_memory().unwrap();
    db.history_enable_global(RetentionType::Unlimited).unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c", b"d"]).unwrap();
    db.ltrim("mylist", 1, 2).unwrap();

    let history = db.history_get("mylist", None, None, None).unwrap();
    let ops: Vec<&str> = history.iter().map(|h| h.operation.as_str()).collect();
    assert!(ops.contains(&"LTRIM"), "LTRIM should be recorded in history, got: {:?}", ops);
}

#[test]
fn test_ltrim_records_history_when_emptying() {
    // Regression: LTRIM that empties list should still record history
    let db = Db::open_memory().unwrap();
    db.history_enable_global(RetentionType::Unlimited).unwrap();

    db.rpush("mylist", &[b"a", b"b"]).unwrap();
    db.ltrim("mylist", 5, 10).unwrap(); // empty range

    let history = db.history_get("mylist", None, None, None).unwrap();
    let ops: Vec<&str> = history.iter().map(|h| h.operation.as_str()).collect();
    assert!(ops.contains(&"LTRIM"), "LTRIM should be recorded in history even when emptying list, got: {:?}", ops);
}

#[test]
fn test_lrem_records_history() {
    // Regression: LREM did record history only when list was NOT emptied
    let db = Db::open_memory().unwrap();
    db.history_enable_global(RetentionType::Unlimited).unwrap();

    db.rpush("mylist", &[b"a", b"b", b"a"]).unwrap();
    db.lrem("mylist", 1, b"a").unwrap();

    let history = db.history_get("mylist", None, None, None).unwrap();
    let ops: Vec<&str> = history.iter().map(|h| h.operation.as_str()).collect();
    assert!(ops.contains(&"LREM"), "LREM should be recorded in history, got: {:?}", ops);
}

#[test]
fn test_lrem_records_history_when_emptying_list() {
    // Regression: LREM that empties list did NOT record history
    let db = Db::open_memory().unwrap();
    db.history_enable_global(RetentionType::Unlimited).unwrap();

    db.rpush("mylist", &[b"a", b"a"]).unwrap();
    db.lrem("mylist", 0, b"a").unwrap();

    // Note: record_history re-creates a phantom key entry (type=0) for
    // anchoring history, so we can't check exists/llen here.
    // Key deletion is verified by test_lrem_empties_list_deletes_key.

    let history = db.history_get("mylist", None, None, None).unwrap();
    let ops: Vec<&str> = history.iter().map(|h| h.operation.as_str()).collect();
    assert!(
        ops.contains(&"LREM"),
        "LREM should record history even when it empties the list, got: {:?}",
        ops
    );
}

// ============================================================
// LINSERT rebalance regression
// ============================================================

#[test]
fn test_linsert_survives_rebalance() {
    // Regression: after rebalance, LINSERT used N+1 queries to re-find
    // the pivot. Now it uses the stable logical index.
    // Force rebalance by inserting between two adjacent positions
    // until the gap is exhausted.
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"start", b"end"]).unwrap();

    // Insert many elements between start and end to eventually exhaust gap
    // LIST_GAP is 1_000_000 so we need log2(1_000_000) ≈ 20 inserts to force rebalance
    let mut prev = b"start".to_vec();
    for i in 0..25u32 {
        let val = format!("item_{:03}", i).into_bytes();
        let len = db.linsert("mylist", false, &prev, &val).unwrap();
        assert!(len > 0, "LINSERT should succeed at iteration {}", i);
        prev = val;
    }

    // Verify all elements are in correct order
    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items.len(), 27); // start + 25 items + end
    assert_eq!(items[0], b"start".to_vec());
    assert_eq!(items[26], b"end".to_vec());
    for i in 0..25u32 {
        let expected = format!("item_{:03}", i).into_bytes();
        assert_eq!(items[i as usize + 1], expected);
    }
}

#[test]
fn test_linsert_before_survives_rebalance() {
    // Same as above but using BEFORE instead of AFTER
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"start", b"end"]).unwrap();

    // Insert many elements before "end"; each goes directly before "end"
    // so they accumulate in insertion order: before_000, before_001, ...
    let pivot = b"end".to_vec();
    for i in 0..25u32 {
        let val = format!("before_{:03}", i).into_bytes();
        let len = db.linsert("mylist", true, &pivot, &val).unwrap();
        assert!(len > 0, "LINSERT BEFORE should succeed at iteration {}", i);
    }

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items.len(), 27);
    assert_eq!(items[0], b"start".to_vec());
    assert_eq!(items[26], b"end".to_vec());
    for i in 0..25u32 {
        let expected = format!("before_{:03}", i).into_bytes();
        assert_eq!(items[i as usize + 1], expected);
    }
}
