use crate::db::*;
// =========================================================================
// FT.* RediSearch-compatible tests (Session 23)
// =========================================================================

#[test]
fn test_ft_create_basic() {
    use crate::types::{FtField, FtOnType};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title"), FtField::text("body")];

    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Verify index was created
    let indexes = db.ft_list().unwrap();
    assert_eq!(indexes, vec!["idx"]);
}

#[test]
fn test_ft_create_duplicate_error() {
    use crate::types::{FtField, FtOnType};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Creating same index again should fail
    let result = db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema);
    assert!(result.is_err());
}

#[test]
fn test_ft_create_with_multiple_field_types() {
    use crate::types::{FtField, FtFieldType, FtOnType};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("title").sortable(),
        FtField::numeric("price"),
        FtField::tag("category"),
    ];

    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    let info = db.ft_info("products").unwrap().unwrap();
    assert_eq!(info.name, "products");
    assert_eq!(info.schema.len(), 3);
    assert!(info
        .schema
        .iter()
        .any(|f| f.name == "title" && matches!(f.field_type, FtFieldType::Text)));
    assert!(info
        .schema
        .iter()
        .any(|f| f.name == "price" && matches!(f.field_type, FtFieldType::Numeric)));
    assert!(info
        .schema
        .iter()
        .any(|f| f.name == "category" && matches!(f.field_type, FtFieldType::Tag)));
}

#[test]
fn test_ft_dropindex() {
    use crate::types::{FtField, FtOnType};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    assert_eq!(db.ft_list().unwrap().len(), 1);

    let dropped = db.ft_dropindex("idx", false).unwrap();
    assert!(dropped);

    assert_eq!(db.ft_list().unwrap().len(), 0);
}

#[test]
fn test_ft_dropindex_nonexistent() {
    let db = Db::open_memory().unwrap();

    let dropped = db.ft_dropindex("nonexistent", false).unwrap();
    assert!(!dropped);
}

#[test]
fn test_ft_list_empty() {
    let db = Db::open_memory().unwrap();

    let indexes = db.ft_list().unwrap();
    assert!(indexes.is_empty());
}

#[test]
fn test_ft_list_multiple() {
    use crate::types::{FtField, FtOnType};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx1", FtOnType::Hash, &["a:"], &schema)
        .unwrap();
    db.ft_create("idx2", FtOnType::Hash, &["b:"], &schema)
        .unwrap();
    db.ft_create("idx3", FtOnType::Json, &["c:"], &schema)
        .unwrap();

    let indexes = db.ft_list().unwrap();
    assert_eq!(indexes.len(), 3);
    assert!(indexes.contains(&"idx1".to_string()));
    assert!(indexes.contains(&"idx2".to_string()));
    assert!(indexes.contains(&"idx3".to_string()));
}

#[test]
fn test_ft_info() {
    use crate::types::{FtField, FtOnType};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title").sortable(), FtField::text("body")];
    db.ft_create("myidx", FtOnType::Hash, &["doc:", "article:"], &schema)
        .unwrap();

    let info = db.ft_info("myidx").unwrap().unwrap();
    assert_eq!(info.name, "myidx");
    assert_eq!(info.on_type, FtOnType::Hash);
    assert_eq!(info.prefixes, vec!["doc:", "article:"]);
    assert_eq!(info.schema.len(), 2);
    assert!(info.schema[0].sortable); // title is sortable
}

#[test]
fn test_ft_info_nonexistent() {
    let db = Db::open_memory().unwrap();

    let info = db.ft_info("nonexistent").unwrap();
    assert!(info.is_none());
}

#[test]
fn test_ft_alter_add_field() {
    use crate::types::{FtField, FtFieldType, FtOnType};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Add a new field
    db.ft_alter("idx", FtField::numeric("views")).unwrap();

    let info = db.ft_info("idx").unwrap().unwrap();
    assert_eq!(info.schema.len(), 2);
    assert!(info
        .schema
        .iter()
        .any(|f| f.name == "views" && matches!(f.field_type, FtFieldType::Numeric)));
}

#[test]
fn test_ft_alter_duplicate_field_error() {
    use crate::types::{FtField, FtOnType};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Adding same field again should fail
    let result = db.ft_alter("idx", FtField::text("title"));
    assert!(result.is_err());
}

#[test]
fn test_ft_alias_add_del() {
    use crate::types::{FtField, FtOnType};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title")];
    db.ft_create("myindex", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Add alias
    db.ft_aliasadd("myalias", "myindex").unwrap();

    // Delete alias
    let deleted = db.ft_aliasdel("myalias").unwrap();
    assert!(deleted);

    // Delete again should return false
    let deleted2 = db.ft_aliasdel("myalias").unwrap();
    assert!(!deleted2);
}

#[test]
fn test_ft_alias_update() {
    use crate::types::{FtField, FtOnType};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title")];
    db.ft_create("idx1", FtOnType::Hash, &["a:"], &schema)
        .unwrap();
    db.ft_create("idx2", FtOnType::Hash, &["b:"], &schema)
        .unwrap();

    db.ft_aliasadd("alias", "idx1").unwrap();

    // Update alias to point to idx2
    db.ft_aliasupdate("alias", "idx2").unwrap();

    // Should succeed (alias exists and idx2 exists)
}

#[test]
fn test_ft_synonyms() {
    use crate::types::{FtField, FtOnType};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Add synonyms
    db.ft_synupdate("idx", "grp1", &["happy", "joyful", "glad"])
        .unwrap();
    db.ft_synupdate("idx", "grp2", &["sad", "unhappy", "melancholy"])
        .unwrap();

    // Dump synonyms
    let groups = db.ft_syndump("idx").unwrap();
    assert_eq!(groups.len(), 2);

    let grp1 = groups.iter().find(|(id, _)| id == "grp1").unwrap();
    assert_eq!(grp1.1.len(), 3);
    assert!(grp1.1.contains(&"happy".to_string()));
    assert!(grp1.1.contains(&"joyful".to_string()));
    assert!(grp1.1.contains(&"glad".to_string()));
}

#[test]
fn test_ft_suggestions_basic() {
    let db = Db::open_memory().unwrap();

    // Add suggestions
    db.ft_sugadd("autocomplete", "hello world", 1.0, None)
        .unwrap();
    db.ft_sugadd("autocomplete", "hello there", 2.0, None)
        .unwrap();
    db.ft_sugadd("autocomplete", "goodbye", 1.0, None).unwrap();

    // Get suggestions
    let suggestions = db.ft_sugget("autocomplete", "hel", false, 10).unwrap();
    assert_eq!(suggestions.len(), 2);
    // Higher score should come first
    assert_eq!(suggestions[0].string, "hello there");
    assert_eq!(suggestions[1].string, "hello world");
}

#[test]
fn test_ft_suggestions_fuzzy() {
    let db = Db::open_memory().unwrap();

    db.ft_sugadd("ac", "hello world", 1.0, None).unwrap();
    db.ft_sugadd("ac", "world hello", 1.0, None).unwrap();

    // Fuzzy search (contains "ello")
    let suggestions = db.ft_sugget("ac", "ello", true, 10).unwrap();
    assert_eq!(suggestions.len(), 2);
}

#[test]
fn test_ft_suggestions_with_payload() {
    let db = Db::open_memory().unwrap();

    db.ft_sugadd("ac", "suggestion1", 1.0, Some("payload1"))
        .unwrap();

    let suggestions = db.ft_sugget("ac", "sug", false, 10).unwrap();
    assert_eq!(suggestions.len(), 1);
    assert_eq!(suggestions[0].payload, Some("payload1".to_string()));
}

#[test]
fn test_ft_sugdel() {
    let db = Db::open_memory().unwrap();

    db.ft_sugadd("ac", "hello", 1.0, None).unwrap();
    db.ft_sugadd("ac", "world", 1.0, None).unwrap();

    assert_eq!(db.ft_suglen("ac").unwrap(), 2);

    let deleted = db.ft_sugdel("ac", "hello").unwrap();
    assert!(deleted);

    assert_eq!(db.ft_suglen("ac").unwrap(), 1);

    // Delete non-existent
    let deleted2 = db.ft_sugdel("ac", "nonexistent").unwrap();
    assert!(!deleted2);
}

#[test]
fn test_ft_suglen() {
    let db = Db::open_memory().unwrap();

    assert_eq!(db.ft_suglen("ac").unwrap(), 0);

    db.ft_sugadd("ac", "one", 1.0, None).unwrap();
    assert_eq!(db.ft_suglen("ac").unwrap(), 1);

    db.ft_sugadd("ac", "two", 1.0, None).unwrap();
    assert_eq!(db.ft_suglen("ac").unwrap(), 2);

    db.ft_sugadd("ac", "three", 1.0, None).unwrap();
    assert_eq!(db.ft_suglen("ac").unwrap(), 3);
}

#[test]
fn test_ft_sugadd_update_score() {
    let db = Db::open_memory().unwrap();

    // Add with score 1.0
    db.ft_sugadd("ac", "hello", 1.0, None).unwrap();

    // Add same string with higher score - should update
    db.ft_sugadd("ac", "hello", 5.0, None).unwrap();

    // Should still be just 1 entry
    assert_eq!(db.ft_suglen("ac").unwrap(), 1);

    let suggestions = db.ft_sugget("ac", "hel", false, 10).unwrap();
    assert_eq!(suggestions[0].score, 5.0);
}

#[test]
fn test_ft_create_json_type() {
    use crate::types::{FtField, FtOnType};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("$.name"), FtField::numeric("$.price")];

    db.ft_create("jsonidx", FtOnType::Json, &["product:"], &schema)
        .unwrap();

    let info = db.ft_info("jsonidx").unwrap().unwrap();
    assert_eq!(info.on_type, FtOnType::Json);
}

#[test]
fn test_ft_json_indexing_debug() {
    use crate::types::{FtField, FtOnType};

    let db = Db::open_memory().unwrap();

    // Create JSON index
    let schema = vec![FtField::text("$.title")];
    db.ft_create("test_idx", FtOnType::Json, &["item:"], &schema)
        .unwrap();

    // Get index ID
    let conn = db.core.conn.lock().unwrap();
    let index_id: i64 = conn
        .query_row(
            "SELECT id FROM ft_indexes WHERE name = 'test_idx'",
            [],
            |row| row.get(0),
        )
        .unwrap();

    // Check FTS5 table exists
    let table_exists: i64 = conn
        .query_row(
            &format!(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='fts_idx_{}'",
                index_id
            ),
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(table_exists, 1, "FTS5 table should exist");
    drop(conn);

    // Create JSON document (this should trigger indexing)
    let result = db.json_set(
        "item:1",
        "$",
        r#"{"title": "Test Document"}"#,
        false,
        false,
    );
    assert!(result.is_ok(), "json_set should succeed");

    // Check key was created
    let conn = db.core.conn.lock().unwrap();
    let key_id: i64 = conn
        .query_row(
            "SELECT id FROM keys WHERE key = 'item:1'",
            [],
            |row| row.get(0),
        )
        .unwrap();

    // Check FTS5 table has data
    let fts_count: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*) FROM fts_idx_{}", index_id),
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(fts_count, 1, "FTS5 table should have 1 row, key_id={}", key_id);
}

#[test]
fn test_ft_search_json_documents() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    // Create JSON index with JSONPath fields
    let schema = vec![
        FtField::text("$.title"),
        FtField::text("$.description"),
        FtField::numeric("$.price"),
    ];
    db.ft_create("products", FtOnType::Json, &["product:"], &schema)
        .unwrap();

    // Create JSON documents
    db.json_set(
        "product:1",
        "$",
        r#"{"title": "Redis Handbook", "description": "Learn caching and data structures", "price": 29.99}"#,
        false,
        false,
    )
    .unwrap();

    db.json_set(
        "product:2",
        "$",
        r#"{"title": "SQLite Guide", "description": "Master embedded databases", "price": 19.99}"#,
        false,
        false,
    )
    .unwrap();

    db.json_set(
        "product:3",
        "$",
        r#"{"title": "Python Cookbook", "description": "Practical programming recipes", "price": 39.99}"#,
        false,
        false,
    )
    .unwrap();

    // Search for documents containing "database"
    let opts = FtSearchOptions::new();
    let (total, results) = db.ft_search("products", "databases", &opts).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "product:2");

    // Search for documents containing "redis" or "sqlite"
    let (total, _results) = db.ft_search("products", "Redis | SQLite", &opts).unwrap();
    assert_eq!(total, 2);

    // Search with phrase
    let (total, results) = db.ft_search("products", "\"data structures\"", &opts).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "product:1");
}

#[test]
fn test_ft_search_json_auto_reindex_on_update() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    // Create JSON index
    let schema = vec![FtField::text("$.name"), FtField::text("$.bio")];
    db.ft_create("users", FtOnType::Json, &["user:"], &schema)
        .unwrap();

    // Create initial document
    db.json_set(
        "user:1",
        "$",
        r#"{"name": "Alice Smith", "bio": "Software engineer"}"#,
        false,
        false,
    )
    .unwrap();

    // Search for Alice
    let opts = FtSearchOptions::new();
    let (total, _results) = db.ft_search("users", "Alice", &opts).unwrap();
    assert_eq!(total, 1);

    // Update the document using JSON.SET
    db.json_set(
        "user:1",
        "$.name",
        "\"Bob Jones\"",
        false,
        false,
    )
    .unwrap();

    // Search for Alice should now return 0
    let (total, _results) = db.ft_search("users", "Alice", &opts).unwrap();
    assert_eq!(total, 0);

    // Search for Bob should now return 1
    let (total, _results) = db.ft_search("users", "Bob", &opts).unwrap();
    assert_eq!(total, 1);
}

#[test]
fn test_ft_search_json_merge_reindex() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    // Create JSON index
    let schema = vec![FtField::text("$.title")];
    db.ft_create("articles", FtOnType::Json, &["article:"], &schema)
        .unwrap();

    // Create initial document
    db.json_set(
        "article:1",
        "$",
        r#"{"title": "Introduction to Rust"}"#,
        false,
        false,
    )
    .unwrap();

    // Search for Rust
    let opts = FtSearchOptions::new();
    let (total, _results) = db.ft_search("articles", "Rust", &opts).unwrap();
    assert_eq!(total, 1);

    // Merge to update title
    db.json_merge("article:1", "$", r#"{"title": "Advanced Python Programming"}"#)
        .unwrap();

    // Search for Rust should return 0
    let (total, _results) = db.ft_search("articles", "Rust", &opts).unwrap();
    assert_eq!(total, 0);

    // Search for Python should return 1
    let (total, _results) = db.ft_search("articles", "Python", &opts).unwrap();
    assert_eq!(total, 1);
}

#[test]
fn test_ft_search_json_multiple_prefixes() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    // Create JSON index with multiple prefixes
    let schema = vec![FtField::text("$.name")];
    db.ft_create("items", FtOnType::Json, &["product:", "service:"], &schema)
        .unwrap();

    // Create documents with different prefixes
    db.json_set("product:laptop", "$", r#"{"name": "Gaming Laptop"}"#, false, false).unwrap();
    db.json_set("service:repair", "$", r#"{"name": "Laptop Repair Service"}"#, false, false).unwrap();
    db.json_set("other:item", "$", r#"{"name": "Other Laptop"}"#, false, false).unwrap();

    let opts = FtSearchOptions::new();

    // Search should find both product: and service: keys
    let (total, results) = db.ft_search("items", "Laptop", &opts).unwrap();
    assert_eq!(total, 2);

    // Verify the correct keys are returned
    let keys: Vec<&str> = results.iter().map(|r| r.key.as_str()).collect();
    assert!(keys.contains(&"product:laptop"));
    assert!(keys.contains(&"service:repair"));
    assert!(!keys.contains(&"other:item")); // Should not match "other:" prefix
}

#[test]
fn test_ft_search_json_numeric_field_indexed() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    // Create JSON index with text and numeric fields
    let schema = vec![
        FtField::text("$.name"),
        FtField::numeric("$.price"),
    ];
    db.ft_create("products", FtOnType::Json, &["item:"], &schema).unwrap();

    db.json_set("item:1", "$", r#"{"name": "Cheap Widget", "price": 9.99}"#, false, false).unwrap();
    db.json_set("item:2", "$", r#"{"name": "Medium Gadget", "price": 49.99}"#, false, false).unwrap();
    db.json_set("item:3", "$", r#"{"name": "Expensive Widget", "price": 199.99}"#, false, false).unwrap();

    let opts = FtSearchOptions::new();

    // Search for all widgets (2 items have "Widget" in name)
    let (total, _results) = db.ft_search("products", "Widget", &opts).unwrap();
    assert_eq!(total, 2); // Cheap and Expensive widgets

    // Search for gadget
    let (total, _results) = db.ft_search("products", "Gadget", &opts).unwrap();
    assert_eq!(total, 1); // Only Medium gadget

    // Search for specific price adjective
    let (total, results) = db.ft_search("products", "Cheap", &opts).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "item:1");

    let (total, results) = db.ft_search("products", "Expensive", &opts).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "item:3");
}

#[test]
fn test_ft_search_json_nested_paths() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    // Create JSON index with nested path fields
    let schema = vec![
        FtField::text("$.author.name"),
        FtField::text("$.metadata.category"),
    ];
    db.ft_create("books", FtOnType::Json, &["book:"], &schema).unwrap();

    db.json_set(
        "book:1",
        "$",
        r#"{"title": "Rust Programming", "author": {"name": "John Smith", "email": "john@example.com"}, "metadata": {"category": "Programming", "pages": 500}}"#,
        false,
        false,
    ).unwrap();

    db.json_set(
        "book:2",
        "$",
        r#"{"title": "Python Basics", "author": {"name": "Jane Doe"}, "metadata": {"category": "Programming"}}"#,
        false,
        false,
    ).unwrap();

    db.json_set(
        "book:3",
        "$",
        r#"{"title": "Cooking Guide", "author": {"name": "Chef Bob"}, "metadata": {"category": "Lifestyle"}}"#,
        false,
        false,
    ).unwrap();

    let opts = FtSearchOptions::new();

    // Search by nested author name
    let (total, results) = db.ft_search("books", "John", &opts).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "book:1");

    // Search by nested category
    let (total, _results) = db.ft_search("books", "Programming", &opts).unwrap();
    assert_eq!(total, 2);

    // Search by author name that doesn't exist
    let (total, _results) = db.ft_search("books", "Alice", &opts).unwrap();
    assert_eq!(total, 0);
}

#[test]
fn test_ft_search_json_delete_unindex() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("$.content")];
    db.ft_create("notes", FtOnType::Json, &["note:"], &schema).unwrap();

    db.json_set("note:1", "$", r#"{"content": "Important meeting tomorrow"}"#, false, false).unwrap();
    db.json_set("note:2", "$", r#"{"content": "Meeting notes from today"}"#, false, false).unwrap();

    let opts = FtSearchOptions::new();

    // Both notes should be found
    let (total, _results) = db.ft_search("notes", "meeting", &opts).unwrap();
    assert_eq!(total, 2);

    // Delete one note
    db.del(&["note:1"]).unwrap();

    // Only one note should remain
    let (total, results) = db.ft_search("notes", "meeting", &opts).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "note:2");
}

#[test]
fn test_ft_search_json_empty_and_missing_fields() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("$.title"),
        FtField::text("$.description"),
    ];
    db.ft_create("docs", FtOnType::Json, &["doc:"], &schema).unwrap();

    // Document with both fields
    db.json_set("doc:1", "$", r#"{"title": "Complete Document", "description": "Has all fields"}"#, false, false).unwrap();

    // Document missing description
    db.json_set("doc:2", "$", r#"{"title": "Partial Document"}"#, false, false).unwrap();

    // Document with empty title
    db.json_set("doc:3", "$", r#"{"title": "", "description": "Empty title doc"}"#, false, false).unwrap();

    let opts = FtSearchOptions::new();

    // Search for "Document"
    let (total, _results) = db.ft_search("docs", "Document", &opts).unwrap();
    assert_eq!(total, 2); // doc:1 and doc:2

    // Search for "Empty"
    let (total, results) = db.ft_search("docs", "Empty", &opts).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "doc:3");
}

#[test]
fn test_ft_search_json_multiple_indexes() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    // Create two different indexes on the same prefix but different fields
    let schema1 = vec![FtField::text("$.title")];
    db.ft_create("idx_title", FtOnType::Json, &["item:"], &schema1).unwrap();

    let schema2 = vec![FtField::text("$.body")];
    db.ft_create("idx_body", FtOnType::Json, &["item:"], &schema2).unwrap();

    db.json_set(
        "item:1",
        "$",
        r#"{"title": "Rust Programming", "body": "Learn about ownership and borrowing"}"#,
        false,
        false,
    ).unwrap();

    db.json_set(
        "item:2",
        "$",
        r#"{"title": "Python Basics", "body": "Introduction to Rust and Python"}"#,
        false,
        false,
    ).unwrap();

    let opts = FtSearchOptions::new();

    // Search title index for "Rust"
    let (total, results) = db.ft_search("idx_title", "Rust", &opts).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "item:1");

    // Search body index for "Rust" - only item:2 mentions Rust in body
    let (total, results) = db.ft_search("idx_body", "Rust", &opts).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "item:2");

    // Search title index for "Python"
    let (total, results) = db.ft_search("idx_title", "Python", &opts).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "item:2");
}

#[test]
fn test_ft_search_json_array_mutation_reindex() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("$.tags")];
    db.ft_create("tagged", FtOnType::Json, &["item:"], &schema).unwrap();

    // Create document with array
    db.json_set("item:1", "$", r#"{"tags": ["rust", "programming"]}"#, false, false).unwrap();

    let opts = FtSearchOptions::new();

    // Initial search - array serializes to JSON
    let (total, _results) = db.ft_search("tagged", "rust", &opts).unwrap();
    assert_eq!(total, 1);

    // Append to array using JSON.ARRAPPEND
    db.json_arrappend("item:1", "$.tags", &["\"python\""]).unwrap();

    // Should still find the document (now has rust, programming, python)
    let (total, _results) = db.ft_search("tagged", "python", &opts).unwrap();
    assert_eq!(total, 1);
}

#[test]
fn test_ft_search_json_strappend_reindex() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("$.content")];
    db.ft_create("posts", FtOnType::Json, &["post:"], &schema).unwrap();

    db.json_set("post:1", "$", r#"{"content": "Hello"}"#, false, false).unwrap();

    let opts = FtSearchOptions::new();

    // Search before append
    let (total, _results) = db.ft_search("posts", "World", &opts).unwrap();
    assert_eq!(total, 0);

    // Append to string
    db.json_strappend("post:1", Some("$.content"), "\" World\"").unwrap();

    // Should find after append
    let (total, _results) = db.ft_search("posts", "World", &opts).unwrap();
    assert_eq!(total, 1);
}

#[test]
fn test_ft_search_json_numincrby_reindex() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    // Create index with text field
    let schema = vec![FtField::text("$.name")];
    db.ft_create("scores", FtOnType::Json, &["player:"], &schema).unwrap();

    db.json_set("player:1", "$", r#"{"name": "Alice", "score": 100}"#, false, false).unwrap();
    db.json_set("player:2", "$", r#"{"name": "Bob", "score": 50}"#, false, false).unwrap();

    let opts = FtSearchOptions::new();

    // Verify initial search works
    let (total, _results) = db.ft_search("scores", "Alice", &opts).unwrap();
    assert_eq!(total, 1);

    // Increment score - should trigger reindex
    db.json_numincrby("player:1", "$.score", 100.0).unwrap();

    // Search should still work after numincrby (document still indexed)
    let (total, results) = db.ft_search("scores", "Alice", &opts).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "player:1");

    // Verify both players are still searchable
    let (total, _results) = db.ft_search("scores", "Bob", &opts).unwrap();
    assert_eq!(total, 1);
}

#[test]
fn test_ft_search_json_special_characters() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("$.text")];
    db.ft_create("special", FtOnType::Json, &["doc:"], &schema).unwrap();

    // Document with special characters
    db.json_set("doc:1", "$", r#"{"text": "Hello, World! How's it going?"}"#, false, false).unwrap();
    db.json_set("doc:2", "$", r#"{"text": "C++ and C# programming"}"#, false, false).unwrap();
    db.json_set("doc:3", "$", r#"{"text": "user@example.com"}"#, false, false).unwrap();

    let opts = FtSearchOptions::new();

    // Search should work with tokenized words
    let (total, _results) = db.ft_search("special", "Hello", &opts).unwrap();
    assert_eq!(total, 1);

    let (total, _results) = db.ft_search("special", "World", &opts).unwrap();
    assert_eq!(total, 1);
}

#[test]
fn test_ft_search_json_unicode() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("$.content")];
    db.ft_create("unicode", FtOnType::Json, &["doc:"], &schema).unwrap();

    // Use Latin characters with accents (tokenizer-friendly unicode)
    db.json_set("doc:1", "$", r#"{"content": "Café résumé naïve"}"#, false, false).unwrap();
    db.json_set("doc:2", "$", r#"{"content": "Über München Größe"}"#, false, false).unwrap();
    db.json_set("doc:3", "$", r#"{"content": "Señor piñata jalapeño"}"#, false, false).unwrap();

    let opts = FtSearchOptions::new();

    // Search for French accented word
    let (total, _results) = db.ft_search("unicode", "Café", &opts).unwrap();
    assert_eq!(total, 1);

    // Search for German word
    let (total, _results) = db.ft_search("unicode", "München", &opts).unwrap();
    assert_eq!(total, 1);

    // Search for Spanish word
    let (total, _results) = db.ft_search("unicode", "Señor", &opts).unwrap();
    assert_eq!(total, 1);
}

#[test]
fn test_ft_search_json_case_insensitive() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("$.title")];
    db.ft_create("titles", FtOnType::Json, &["doc:"], &schema).unwrap();

    db.json_set("doc:1", "$", r#"{"title": "UPPERCASE TITLE"}"#, false, false).unwrap();
    db.json_set("doc:2", "$", r#"{"title": "lowercase title"}"#, false, false).unwrap();
    db.json_set("doc:3", "$", r#"{"title": "MixedCase Title"}"#, false, false).unwrap();

    let opts = FtSearchOptions::new();

    // FTS5 is case-insensitive by default
    let (total, _results) = db.ft_search("titles", "title", &opts).unwrap();
    assert_eq!(total, 3);

    let (total, _results) = db.ft_search("titles", "TITLE", &opts).unwrap();
    assert_eq!(total, 3);

    let (total, _results) = db.ft_search("titles", "uppercase", &opts).unwrap();
    assert_eq!(total, 1);
}

#[test]
fn test_ft_field_options() {
    use crate::types::{FtField, FtOnType};

    let db = Db::open_memory().unwrap();

    let mut tag_field = FtField::tag("tags");
    tag_field.separator = ';';
    tag_field.case_sensitive = true;

    let mut text_field = FtField::text("content");
    text_field.nostem = true;
    text_field.weight = 2.0;

    let schema = vec![tag_field, text_field];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    let info = db.ft_info("idx").unwrap().unwrap();
    let tag = info.schema.iter().find(|f| f.name == "tags").unwrap();
    assert_eq!(tag.separator, ';');
    assert!(tag.case_sensitive);

    let text = info.schema.iter().find(|f| f.name == "content").unwrap();
    assert!(text.nostem);
    assert_eq!(text.weight, 2.0);
}

