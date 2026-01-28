use crate::db::*;
// --- JSON Array Command Tests ---

#[test]
fn test_json_arrappend_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3]"#, false, false).unwrap());
    let new_len = db.json_arrappend("arr", "$", &["4", "5"]).unwrap();
    assert_eq!(new_len, 5);

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[1,2,3,4,5]");
}

#[test]
fn test_json_arrappend_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"items":[1,2]}"#, false, false).unwrap());
    let new_len = db.json_arrappend("obj", "$.items", &["3"]).unwrap();
    assert_eq!(new_len, 3);

    let result = db.json_get("obj", &["$.items"]).unwrap().unwrap();
    assert_eq!(result, "[1,2,3]");
}

#[test]
fn test_json_arrappend_non_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    let result = db.json_arrappend("str", "$", &["1"]);
    assert!(result.is_err());
}

#[test]
fn test_json_arrappend_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let result = db.json_arrappend("nonexistent", "$", &["1"]);
    assert!(result.is_err());
}

#[test]
fn test_json_arrindex_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3,2,4]"#, false, false).unwrap());

    let idx = db.json_arrindex("arr", "$", "2", None, None).unwrap();
    assert_eq!(idx, 1);

    let idx = db.json_arrindex("arr", "$", "5", None, None).unwrap();
    assert_eq!(idx, -1);
}

#[test]
fn test_json_arrindex_with_bounds() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3,2,4]"#, false, false).unwrap());

    // Find second occurrence of 2 by starting after first
    let idx = db.json_arrindex("arr", "$", "2", Some(2), None).unwrap();
    assert_eq!(idx, 3);

    // No match within range
    let idx = db.json_arrindex("arr", "$", "2", Some(0), Some(1)).unwrap();
    assert_eq!(idx, -1);
}

#[test]
fn test_json_arrindex_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"nums":[10,20,30]}"#, false, false).unwrap());
    let idx = db.json_arrindex("obj", "$.nums", "20", None, None).unwrap();
    assert_eq!(idx, 1);
}

#[test]
fn test_json_arrindex_non_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    let result = db.json_arrindex("str", "$", r#""h""#, None, None);
    assert!(result.is_err());
}

#[test]
fn test_json_arrinsert_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3]"#, false, false).unwrap());
    let new_len = db.json_arrinsert("arr", "$", 1, &["10", "20"]).unwrap();
    assert_eq!(new_len, 5);

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[1,10,20,2,3]");
}

#[test]
fn test_json_arrinsert_negative_index() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3]"#, false, false).unwrap());
    let new_len = db.json_arrinsert("arr", "$", -1, &["99"]).unwrap();
    assert_eq!(new_len, 4);

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[1,2,99,3]");
}

#[test]
fn test_json_arrinsert_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"items":["a","c"]}"#, false, false).unwrap());
    let new_len = db.json_arrinsert("obj", "$.items", 1, &[r#""b""#]).unwrap();
    assert_eq!(new_len, 3);

    let result = db.json_get("obj", &["$.items"]).unwrap().unwrap();
    assert_eq!(result, r#"["a","b","c"]"#);
}

#[test]
fn test_json_arrinsert_non_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("num", "$", "42", false, false).unwrap());
    let result = db.json_arrinsert("num", "$", 0, &["1"]);
    assert!(result.is_err());
}

#[test]
fn test_json_arrlen_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3,4,5]"#, false, false).unwrap());
    let len = db.json_arrlen("arr", None).unwrap().unwrap();
    assert_eq!(len, 5);
}

#[test]
fn test_json_arrlen_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"items":["a","b","c"]}"#, false, false).unwrap());
    let len = db.json_arrlen("obj", Some("$.items")).unwrap().unwrap();
    assert_eq!(len, 3);
}

#[test]
fn test_json_arrlen_empty_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[]"#, false, false).unwrap());
    let len = db.json_arrlen("arr", None).unwrap().unwrap();
    assert_eq!(len, 0);
}

#[test]
fn test_json_arrlen_non_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    let result = db.json_arrlen("str", None);
    assert!(result.is_err());
}

#[test]
fn test_json_arrlen_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let len = db.json_arrlen("nonexistent", None).unwrap();
    assert!(len.is_none());
}

#[test]
fn test_json_arrpop_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3]"#, false, false).unwrap());

    // Pop last element (default)
    let popped = db.json_arrpop("arr", None, None).unwrap().unwrap();
    assert_eq!(popped, "3");

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[1,2]");
}

#[test]
fn test_json_arrpop_with_index() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3,4]"#, false, false).unwrap());

    // Pop first element
    let popped = db.json_arrpop("arr", Some("$"), Some(0)).unwrap().unwrap();
    assert_eq!(popped, "1");

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[2,3,4]");
}

#[test]
fn test_json_arrpop_negative_index() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3,4]"#, false, false).unwrap());

    // Pop second-to-last element
    let popped = db.json_arrpop("arr", Some("$"), Some(-2)).unwrap().unwrap();
    assert_eq!(popped, "3");

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[1,2,4]");
}

#[test]
fn test_json_arrpop_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"items":[10,20,30]}"#, false, false).unwrap());
    let popped = db.json_arrpop("obj", Some("$.items"), None).unwrap().unwrap();
    assert_eq!(popped, "30");

    let result = db.json_get("obj", &["$.items"]).unwrap().unwrap();
    assert_eq!(result, "[10,20]");
}

#[test]
fn test_json_arrpop_empty_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[]"#, false, false).unwrap());
    let popped = db.json_arrpop("arr", None, None).unwrap();
    assert!(popped.is_none());
}

#[test]
fn test_json_arrpop_non_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    let result = db.json_arrpop("str", None, None);
    assert!(result.is_err());
}

#[test]
fn test_json_arrtrim_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[0,1,2,3,4,5]"#, false, false).unwrap());
    let new_len = db.json_arrtrim("arr", "$", 1, 3).unwrap();
    assert_eq!(new_len, 3);

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[1,2,3]");
}

#[test]
fn test_json_arrtrim_negative_indices() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[0,1,2,3,4,5]"#, false, false).unwrap());
    // Keep last 3 elements (indices -3 to -1)
    let new_len = db.json_arrtrim("arr", "$", -3, -1).unwrap();
    assert_eq!(new_len, 3);

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[3,4,5]");
}

#[test]
fn test_json_arrtrim_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"nums":[0,1,2,3,4]}"#, false, false).unwrap());
    let new_len = db.json_arrtrim("obj", "$.nums", 1, 2).unwrap();
    assert_eq!(new_len, 2);

    let result = db.json_get("obj", &["$.nums"]).unwrap().unwrap();
    assert_eq!(result, "[1,2]");
}

#[test]
fn test_json_arrtrim_out_of_bounds() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3]"#, false, false).unwrap());
    // start > stop should empty the array
    let new_len = db.json_arrtrim("arr", "$", 5, 10).unwrap();
    assert_eq!(new_len, 0);

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[]");
}

#[test]
fn test_json_arrtrim_non_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    let result = db.json_arrtrim("str", "$", 0, 2);
    assert!(result.is_err());
}

#[test]
fn test_json_arrtrim_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let result = db.json_arrtrim("nonexistent", "$", 0, 1);
    assert!(result.is_err());
}

