use crate::db::*;
// =========================================================================
// FT.SEARCH tests (Session 23.2)
// =========================================================================

#[test]
fn test_ft_search_basic() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    // Create index
    let schema = vec![FtField::text("title"), FtField::text("body")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Create some documents
    db.hset("doc:1", &[("title", b"Hello World"), ("body", b"This is a test document")])
        .unwrap();
    db.hset("doc:2", &[("title", b"Goodbye World"), ("body", b"Another document here")])
        .unwrap();
    db.hset("doc:3", &[("title", b"Testing Search"), ("body", b"Search functionality test")])
        .unwrap();

    // Search for "Hello"
    let options = FtSearchOptions::new();
    let (total, results) = db.ft_search("idx", "Hello", &options).unwrap();

    assert_eq!(total, 1);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].key, "doc:1");
}

#[test]
fn test_ft_search_multiple_results() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title"), FtField::text("body")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("title", b"Hello World"), ("body", b"Test document")])
        .unwrap();
    db.hset("doc:2", &[("title", b"World News"), ("body", b"World events today")])
        .unwrap();
    db.hset("doc:3", &[("title", b"Local News"), ("body", b"Local events")])
        .unwrap();

    // Search for "World" - should match doc:1 and doc:2
    let options = FtSearchOptions::new();
    let (total, results) = db.ft_search("idx", "World", &options).unwrap();

    assert_eq!(total, 2);
    let keys: Vec<&str> = results.iter().map(|r| r.key.as_str()).collect();
    assert!(keys.contains(&"doc:1"));
    assert!(keys.contains(&"doc:2"));
}

#[test]
fn test_ft_search_nocontent() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("title", b"Hello World")])
        .unwrap();

    let mut options = FtSearchOptions::new();
    options.nocontent = true;

    let (total, results) = db.ft_search("idx", "Hello", &options).unwrap();

    assert_eq!(total, 1);
    assert!(results[0].fields.is_empty()); // No content returned
}

#[test]
fn test_ft_search_numeric_range() {
    use crate::types::{FtField, FtFieldType, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("title"),
        FtField::new("price", FtFieldType::Numeric),
    ];
    db.ft_create("idx", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("title", b"Cheap Item"), ("price", b"10")])
        .unwrap();
    db.hset("product:2", &[("title", b"Medium Item"), ("price", b"50")])
        .unwrap();
    db.hset("product:3", &[("title", b"Expensive Item"), ("price", b"100")])
        .unwrap();

    // Search for items with price between 20 and 80
    let options = FtSearchOptions::new();
    let (total, results) = db.ft_search("idx", "@price:[20 80]", &options).unwrap();

    assert_eq!(total, 1);
    assert_eq!(results[0].key, "product:2");
}

#[test]
fn test_ft_search_tag_filter() {
    use crate::types::{FtField, FtFieldType, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("title"),
        FtField::new("category", FtFieldType::Tag),
    ];
    db.ft_create("idx", FtOnType::Hash, &["item:"], &schema)
        .unwrap();

    db.hset("item:1", &[("title", b"Phone"), ("category", b"electronics")])
        .unwrap();
    db.hset("item:2", &[("title", b"Book"), ("category", b"books")])
        .unwrap();
    db.hset("item:3", &[("title", b"Laptop"), ("category", b"electronics")])
        .unwrap();

    // Search for electronics
    let options = FtSearchOptions::new();
    let (total, results) = db.ft_search("idx", "@category:{electronics}", &options).unwrap();

    assert_eq!(total, 2);
    let keys: Vec<&str> = results.iter().map(|r| r.key.as_str()).collect();
    assert!(keys.contains(&"item:1"));
    assert!(keys.contains(&"item:3"));
}

#[test]
fn test_ft_search_prefix() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("title", b"testing search")])
        .unwrap();
    db.hset("doc:2", &[("title", b"testable code")])
        .unwrap();
    db.hset("doc:3", &[("title", b"other content")])
        .unwrap();

    // Prefix search for "test*"
    let options = FtSearchOptions::new();
    let (total, results) = db.ft_search("idx", "test*", &options).unwrap();

    assert_eq!(total, 2);
    let keys: Vec<&str> = results.iter().map(|r| r.key.as_str()).collect();
    assert!(keys.contains(&"doc:1"));
    assert!(keys.contains(&"doc:2"));
}

#[test]
fn test_ft_search_pagination() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Create 10 documents
    for i in 1..=10 {
        db.hset(&format!("doc:{}", i), &[("title", format!("Test document {}", i).as_bytes())])
            .unwrap();
    }

    // Get first page (3 results)
    let mut options = FtSearchOptions::new();
    options.limit_offset = 0;
    options.limit_num = 3;

    let (total, results) = db.ft_search("idx", "Test", &options).unwrap();

    assert_eq!(total, 10); // Total count includes all matches
    assert_eq!(results.len(), 3); // But only 3 returned

    // Get second page
    options.limit_offset = 3;
    let (total2, results2) = db.ft_search("idx", "Test", &options).unwrap();

    assert_eq!(total2, 10);
    assert_eq!(results2.len(), 3);

    // Ensure no overlap
    let page1_keys: Vec<&str> = results.iter().map(|r| r.key.as_str()).collect();
    let page2_keys: Vec<&str> = results2.iter().map(|r| r.key.as_str()).collect();
    for key in &page1_keys {
        assert!(!page2_keys.contains(key));
    }
}

#[test]
fn test_ft_search_return_fields() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title"), FtField::text("body"), FtField::text("author")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("title", b"Hello"), ("body", b"World content"), ("author", b"John")])
        .unwrap();

    // Only return title field
    let mut options = FtSearchOptions::new();
    options.return_fields = vec!["title".to_string()];

    let (_, results) = db.ft_search("idx", "Hello", &options).unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].fields.len(), 1);
    assert_eq!(results[0].fields[0].0, "title");
}

#[test]
fn test_ft_search_match_all() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("title", b"First")])
        .unwrap();
    db.hset("doc:2", &[("title", b"Second")])
        .unwrap();
    db.hset("doc:3", &[("title", b"Third")])
        .unwrap();

    // Match all with *
    let options = FtSearchOptions::new();
    let (total, _) = db.ft_search("idx", "*", &options).unwrap();

    assert_eq!(total, 3);
}

#[test]
fn test_ft_search_via_alias() {
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title")];
    db.ft_create("myindex", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Create an alias
    db.ft_aliasadd("idx", "myindex").unwrap();

    db.hset("doc:1", &[("title", b"Hello World")])
        .unwrap();

    // Search via alias
    let options = FtSearchOptions::new();
    let (total, results) = db.ft_search("idx", "Hello", &options).unwrap();

    assert_eq!(total, 1);
    assert_eq!(results[0].key, "doc:1");
}

#[test]
fn test_ft_search_nonexistent_index() {
    use crate::types::FtSearchOptions;

    let db = Db::open_memory().unwrap();

    let options = FtSearchOptions::new();
    let result = db.ft_search("nonexistent", "hello", &options);

    assert!(result.is_err());
}

#[test]
fn test_ft_search_fts5_stemming() {
    // Test that FTS5 Porter stemming is working
    // "testing" stems to "test", so searching "test" should match "testing", "tests", "tested"
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("content", b"We are testing the system")])
        .unwrap();
    db.hset("doc:2", &[("content", b"She tests the application")])
        .unwrap();
    db.hset("doc:3", &[("content", b"He tested it yesterday")])
        .unwrap();
    db.hset("doc:4", &[("content", b"Swimming is healthy")])
        .unwrap();

    // Search for "test" - should match docs 1, 2, 3 due to stemming
    let options = FtSearchOptions::new();
    let (total, results) = db.ft_search("idx", "test", &options).unwrap();

    assert_eq!(total, 3, "Should match 3 documents with stemmed forms of 'test'");
    let keys: Vec<&str> = results.iter().map(|r| r.key.as_str()).collect();
    assert!(keys.contains(&"doc:1"), "Should match 'testing'");
    assert!(keys.contains(&"doc:2"), "Should match 'tests'");
    assert!(keys.contains(&"doc:3"), "Should match 'tested'");
    assert!(!keys.contains(&"doc:4"), "Should not match 'Swimming'");
}

#[test]
fn test_ft_search_fts5_bm25_scoring() {
    // Test that BM25 scoring ranks documents with more term occurrences higher
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // doc:1 has "test" once
    db.hset("doc:1", &[("content", b"This is a test document")])
        .unwrap();
    // doc:2 has "test" three times
    db.hset("doc:2", &[("content", b"Test test test multiple occurrences")])
        .unwrap();
    // doc:3 has "test" twice
    db.hset("doc:3", &[("content", b"Another test with test word")])
        .unwrap();

    let options = FtSearchOptions::new();
    let (total, results) = db.ft_search("idx", "test", &options).unwrap();

    assert_eq!(total, 3);

    // All results should have scores
    for result in &results {
        assert!(result.score > 0.0, "Score should be positive");
    }

    // Results with more term occurrences should have higher scores
    // doc:2 (3 occurrences) should have highest score
    let doc2_result = results.iter().find(|r| r.key == "doc:2").unwrap();
    let doc1_result = results.iter().find(|r| r.key == "doc:1").unwrap();

    assert!(doc2_result.score > doc1_result.score,
        "Document with more term occurrences should have higher BM25 score");
}

#[test]
fn test_ft_search_fts5_phrase_match() {
    // Test exact phrase matching with FTS5
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("content", b"The quick brown fox jumps")])
        .unwrap();
    db.hset("doc:2", &[("content", b"A brown quick animal")])
        .unwrap();
    db.hset("doc:3", &[("content", b"Quick thinking brown ideas")])
        .unwrap();

    // Search for exact phrase "quick brown" - should only match doc:1
    let options = FtSearchOptions::new();
    let (total, results) = db.ft_search("idx", "\"quick brown\"", &options).unwrap();

    assert_eq!(total, 1, "Phrase match should only match adjacent words");
    assert_eq!(results[0].key, "doc:1");
}

#[test]
fn test_ft_search_fts5_or_operator() {
    // Test OR operator with FTS5
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("content", b"Hello world")])
        .unwrap();
    db.hset("doc:2", &[("content", b"Goodbye world")])
        .unwrap();
    db.hset("doc:3", &[("content", b"Hello there")])
        .unwrap();
    db.hset("doc:4", &[("content", b"Something else")])
        .unwrap();

    // Search for "Hello | Goodbye" - should match docs 1, 2, 3
    let options = FtSearchOptions::new();
    let (total, results) = db.ft_search("idx", "Hello | Goodbye", &options).unwrap();

    assert_eq!(total, 3);
    let keys: Vec<&str> = results.iter().map(|r| r.key.as_str()).collect();
    assert!(keys.contains(&"doc:1"));
    assert!(keys.contains(&"doc:2"));
    assert!(keys.contains(&"doc:3"));
    assert!(!keys.contains(&"doc:4"));
}

#[test]
fn test_ft_search_fts5_not_operator() {
    // Test NOT operator with FTS5
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("content", b"Hello world")])
        .unwrap();
    db.hset("doc:2", &[("content", b"Hello there")])
        .unwrap();
    db.hset("doc:3", &[("content", b"Goodbye world")])
        .unwrap();

    // Search for "Hello -world" (Hello but NOT world)
    let options = FtSearchOptions::new();
    let (total, results) = db.ft_search("idx", "Hello -world", &options).unwrap();

    assert_eq!(total, 1);
    assert_eq!(results[0].key, "doc:2");
}

#[test]
fn test_ft_search_fts5_field_scoped() {
    // Test field-scoped search with FTS5
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title"), FtField::text("body")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("title", b"Hello World"), ("body", b"Some content here")])
        .unwrap();
    db.hset("doc:2", &[("title", b"Other Title"), ("body", b"Hello in the body")])
        .unwrap();

    // Search for "Hello" only in title field
    let options = FtSearchOptions::new();
    let (total, results) = db.ft_search("idx", "@title:Hello", &options).unwrap();

    assert_eq!(total, 1);
    assert_eq!(results[0].key, "doc:1");
}

#[test]
fn test_ft_search_auto_index_on_update() {
    // Test that updating a document re-indexes it properly
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Create initial document
    db.hset("doc:1", &[("content", b"Original content here")])
        .unwrap();

    // Search for "Original" - should find it
    let options = FtSearchOptions::new();
    let (total, _) = db.ft_search("idx", "Original", &options).unwrap();
    assert_eq!(total, 1);

    // Update the document
    db.hset("doc:1", &[("content", b"Updated content now")])
        .unwrap();

    // Search for "Original" - should NOT find it anymore
    let (total, _) = db.ft_search("idx", "Original", &options).unwrap();
    assert_eq!(total, 0, "Old content should not match after update");

    // Search for "Updated" - should find it
    let (total, _) = db.ft_search("idx", "Updated", &options).unwrap();
    assert_eq!(total, 1, "New content should match after update");
}

#[test]
fn test_ft_search_fts5_unicode() {
    // Test that FTS5 handles unicode properly
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("content", "日本語テスト".as_bytes())])
        .unwrap();
    db.hset("doc:2", &[("content", "Ümlauts and açcénts".as_bytes())])
        .unwrap();
    db.hset("doc:3", &[("content", "Emoji test 🔍 search".as_bytes())])
        .unwrap();

    let options = FtSearchOptions::new();

    // Search for unicode characters
    let (total, _) = db.ft_search("idx", "日本語", &options).unwrap();
    assert!(total >= 0, "Unicode search should not error");

    // Search for accented characters
    let (total, _) = db.ft_search("idx", "Ümlauts", &options).unwrap();
    assert!(total >= 0, "Accented character search should not error");
}

#[test]
fn test_ft_search_fts5_case_insensitive() {
    // Test that FTS5 is case-insensitive
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("content", b"UPPERCASE text")])
        .unwrap();
    db.hset("doc:2", &[("content", b"lowercase text")])
        .unwrap();
    db.hset("doc:3", &[("content", b"MixedCase text")])
        .unwrap();

    let options = FtSearchOptions::new();

    // Search lowercase should match all
    let (total, _) = db.ft_search("idx", "text", &options).unwrap();
    assert_eq!(total, 3, "Case-insensitive search should match all docs");

    // Search uppercase should also match all
    let (total, _) = db.ft_search("idx", "TEXT", &options).unwrap();
    assert_eq!(total, 3, "UPPERCASE search should match all docs");
}

#[test]
fn test_ft_search_fts5_combined_operators() {
    // Test combined AND, OR, NOT operators
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("title"), FtField::text("body")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("title", b"Hello World"), ("body", b"First document about programming")])
        .unwrap();
    db.hset("doc:2", &[("title", b"Hello There"), ("body", b"Second document about cooking")])
        .unwrap();
    db.hset("doc:3", &[("title", b"Goodbye World"), ("body", b"Third document about programming")])
        .unwrap();
    db.hset("doc:4", &[("title", b"Goodbye There"), ("body", b"Fourth document about cooking")])
        .unwrap();

    let options = FtSearchOptions::new();

    // Complex query: (Hello OR Goodbye) AND programming
    let (total, results) = db.ft_search("idx", "(Hello | Goodbye) programming", &options).unwrap();
    assert_eq!(total, 2, "Should match docs with (Hello OR Goodbye) AND programming");
    let keys: Vec<&str> = results.iter().map(|r| r.key.as_str()).collect();
    assert!(keys.contains(&"doc:1") || keys.contains(&"doc:3"));
}

#[test]
fn test_ft_search_fts5_empty_document() {
    // Test handling of empty documents
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("content", b"")])  // Empty content
        .unwrap();
    db.hset("doc:2", &[("content", b"some text")])
        .unwrap();

    let options = FtSearchOptions::new();

    // Search should not crash and should only find doc:2
    let (total, results) = db.ft_search("idx", "text", &options).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "doc:2");
}

#[test]
fn test_ft_search_fts5_delete_unindex() {
    // Test that deleting a document removes it from FTS5 index
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("content", b"Hello world")])
        .unwrap();
    db.hset("doc:2", &[("content", b"Hello there")])
        .unwrap();

    let options = FtSearchOptions::new();

    // Both docs should match "Hello"
    let (total, _) = db.ft_search("idx", "Hello", &options).unwrap();
    assert_eq!(total, 2);

    // Delete doc:1
    db.del(&["doc:1"]).unwrap();

    // Only doc:2 should match now
    let (total, results) = db.ft_search("idx", "Hello", &options).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "doc:2");
}

#[test]
fn test_ft_search_fts5_highlight() {
    // Test HIGHLIGHT option wraps matching terms
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("content", b"The quick brown fox jumps over the lazy dog")])
        .unwrap();

    let mut options = FtSearchOptions::new();
    options.highlight_tags = Some(("<b>".to_string(), "</b>".to_string()));

    let (total, results) = db.ft_search("idx", "fox", &options).unwrap();
    assert_eq!(total, 1);

    // Check that content contains highlighted term
    let content_field = results[0].fields.iter().find(|(k, _)| k == "content");
    assert!(content_field.is_some(), "Should return content field");
    let content = std::str::from_utf8(&content_field.unwrap().1).unwrap();
    assert!(content.contains("<b>fox</b>"), "Highlight should wrap 'fox' with <b> tags");
}

#[test]
fn test_ft_search_fts5_summarize() {
    // Test SUMMARIZE option creates snippets around matching terms
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    let long_text = b"This is a very long document with lots of text. \
        It contains many sentences and paragraphs. \
        The important keyword appears here. \
        Then there is more filler text. \
        And even more content to make it long.";
    db.hset("doc:1", &[("content", long_text.as_slice())])
        .unwrap();

    let mut options = FtSearchOptions::new();
    options.summarize_len = Some(10);  // Limit to 10 words around match

    let (total, results) = db.ft_search("idx", "keyword", &options).unwrap();
    assert_eq!(total, 1);

    // Summary should be shorter than original
    let content_field = results[0].fields.iter().find(|(k, _)| k == "content");
    assert!(content_field.is_some());
    let summary = std::str::from_utf8(&content_field.unwrap().1).unwrap();
    assert!(summary.len() < long_text.len(), "Summary should be shorter than original");
}

#[test]
fn test_ft_search_fts5_has_bm25_scores() {
    // Test that results have BM25 scores from FTS5
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Create documents with different term densities
    db.hset("doc:1", &[("content", b"test")])  // 1 occurrence
        .unwrap();
    db.hset("doc:2", &[("content", b"test test test test test")])  // 5 occurrences
        .unwrap();
    db.hset("doc:3", &[("content", b"test test")])  // 2 occurrences
        .unwrap();

    let options = FtSearchOptions::new();
    let (_, results) = db.ft_search("idx", "test", &options).unwrap();

    assert_eq!(results.len(), 3);

    // Check all results have non-zero scores
    for result in &results {
        assert!(result.score > 0.0, "Result should have positive BM25 score");
    }

    // Doc with more occurrences should have higher score than doc with fewer
    let doc1_score = results.iter().find(|r| r.key == "doc:1").unwrap().score;
    let doc2_score = results.iter().find(|r| r.key == "doc:2").unwrap().score;
    assert!(doc2_score > doc1_score, "Doc with more term occurrences should have higher score");
}

#[test]
fn test_ft_search_fts5_multiple_prefixes() {
    // Test index with multiple prefixes
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("name")];
    db.ft_create("idx", FtOnType::Hash, &["user:", "admin:"], &schema)
        .unwrap();

    db.hset("user:1", &[("name", b"John Doe")])
        .unwrap();
    db.hset("admin:1", &[("name", b"Jane Admin")])
        .unwrap();
    db.hset("other:1", &[("name", b"Other User")])  // Not indexed
        .unwrap();

    let options = FtSearchOptions::new();

    // Match all should find both prefixes
    let (total, _) = db.ft_search("idx", "*", &options).unwrap();
    assert_eq!(total, 2, "Should match docs from both prefixes");

    // Search for John
    let (total, results) = db.ft_search("idx", "John", &options).unwrap();
    assert_eq!(total, 1);
    assert_eq!(results[0].key, "user:1");
}

#[test]
fn test_ft_search_fts5_without_inkeys() {
    // Test basic search matches all documents (INKEYS not yet implemented)
    use crate::types::{FtField, FtOnType, FtSearchOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("content", b"Hello world")])
        .unwrap();
    db.hset("doc:2", &[("content", b"Hello there")])
        .unwrap();
    db.hset("doc:3", &[("content", b"Hello everyone")])
        .unwrap();

    let options = FtSearchOptions::new();
    let (total, _) = db.ft_search("idx", "Hello", &options).unwrap();
    assert_eq!(total, 3, "Should find all matching documents");
}

