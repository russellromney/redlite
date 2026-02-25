//! Full-Text Search Operations
//!
//! This module implements FTS indexing, search, and management commands.

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value as JsonValue;
use serde_json_path::JsonPath;
use std::collections::HashMap;

use super::{glob_match, Db};
use crate::error::{KvError, Result};
use crate::types::{FtsLevel, FtsResult, FtsStats, KeyType};

impl Db {
    // ===== Session 24.1: Full-Text Search =====

    /// Enable FTS globally (all databases)
    pub fn fts_enable_global(&self) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "INSERT OR REPLACE INTO fts_settings (level, target, enabled) VALUES ('global', '*', 1)",
            [],
        )?;
        Ok(())
    }

    /// Enable FTS for a specific database (0-15)
    pub fn fts_enable_database(&self, db_num: i32) -> Result<()> {
        if !(0..=15).contains(&db_num) {
            return Err(KvError::SyntaxError);
        }
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "INSERT OR REPLACE INTO fts_settings (level, target, enabled) VALUES ('database', ?, 1)",
            params![db_num.to_string()],
        )?;
        Ok(())
    }

    /// Enable FTS for keys matching a glob pattern
    pub fn fts_enable_pattern(&self, pattern: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let target = format!("{}:{}", self.selected_db, pattern);
        conn.execute(
            "INSERT OR REPLACE INTO fts_settings (level, target, enabled) VALUES ('pattern', ?, 1)",
            params![target],
        )?;
        Ok(())
    }

    /// Enable FTS for a specific key
    pub fn fts_enable_key(&self, key: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let target = format!("{}:{}", self.selected_db, key);
        conn.execute(
            "INSERT OR REPLACE INTO fts_settings (level, target, enabled) VALUES ('key', ?, 1)",
            params![target],
        )?;
        Ok(())
    }

    /// Disable FTS globally
    pub fn fts_disable_global(&self) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "UPDATE fts_settings SET enabled = 0 WHERE level = 'global' AND target = '*'",
            [],
        )?;
        Ok(())
    }

    /// Disable FTS for a specific database
    pub fn fts_disable_database(&self, db_num: i32) -> Result<()> {
        if !(0..=15).contains(&db_num) {
            return Err(KvError::SyntaxError);
        }
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "UPDATE fts_settings SET enabled = 0 WHERE level = 'database' AND target = ?",
            params![db_num.to_string()],
        )?;
        Ok(())
    }

    /// Disable FTS for a specific pattern
    pub fn fts_disable_pattern(&self, pattern: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let target = format!("{}:{}", self.selected_db, pattern);
        conn.execute(
            "UPDATE fts_settings SET enabled = 0 WHERE level = 'pattern' AND target = ?",
            params![target],
        )?;
        Ok(())
    }

    /// Disable FTS for a specific key
    pub fn fts_disable_key(&self, key: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let target = format!("{}:{}", self.selected_db, key);
        conn.execute(
            "UPDATE fts_settings SET enabled = 0 WHERE level = 'key' AND target = ?",
            params![target],
        )?;
        Ok(())
    }

    /// Check if FTS is enabled for a specific key (four-tier lookup)
    pub fn is_fts_enabled(&self, key: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // 1. Check key-level config
        let key_target = format!("{}:{}", self.selected_db, key);
        let key_enabled: Option<bool> = conn
            .query_row(
                "SELECT enabled FROM fts_settings WHERE level = 'key' AND target = ? LIMIT 1",
                params![key_target],
                |row| row.get(0),
            )
            .optional()?;

        if let Some(enabled) = key_enabled {
            return Ok(enabled);
        }

        // 2. Check pattern-level configs (match glob patterns)
        let mut stmt = conn.prepare(
            "SELECT target, enabled FROM fts_settings WHERE level = 'pattern' AND target LIKE ?",
        )?;
        let db_prefix = format!("{}:%", self.selected_db);
        let patterns: Vec<(String, bool)> = stmt
            .query_map(params![db_prefix], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        // Check if key matches any pattern (strip db prefix from target)
        for (target, enabled) in patterns {
            if let Some(pattern) = target.strip_prefix(&format!("{}:", self.selected_db)) {
                if glob_match(pattern, key) {
                    return Ok(enabled);
                }
            }
        }

        // 3. Check database-level config
        let db_enabled: Option<bool> = conn
            .query_row(
                "SELECT enabled FROM fts_settings WHERE level = 'database' AND target = ? LIMIT 1",
                params![self.selected_db.to_string()],
                |row| row.get(0),
            )
            .optional()?;

        if let Some(enabled) = db_enabled {
            return Ok(enabled);
        }

        // 4. Fall back to global config
        let global_enabled: Option<bool> = conn
            .query_row(
                "SELECT enabled FROM fts_settings WHERE level = 'global' AND target = '*' LIMIT 1",
                params![],
                |row| row.get(0),
            )
            .optional()?;

        Ok(global_enabled.unwrap_or(false))
    }

    /// Index a key's content in FTS (internal, called on SET when FTS enabled)
    pub fn fts_index(&self, key: &str, content: &[u8]) -> Result<()> {
        // Only index if FTS is enabled for this key
        if !self.is_fts_enabled(key)? {
            return Ok(());
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get or create key_id
        let key_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM keys WHERE db = ? AND key = ? LIMIT 1",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .optional()?;

        let key_id = match key_id {
            Some(id) => id,
            None => return Ok(()), // Key doesn't exist yet, will be indexed on actual SET
        };

        // Convert content to string for FTS indexing
        let content_str = String::from_utf8_lossy(content);

        // Check if already indexed
        let existing_rowid: Option<i64> = conn
            .query_row(
                "SELECT rowid FROM fts_keys WHERE db = ? AND key = ? LIMIT 1",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .optional()?;

        if let Some(rowid) = existing_rowid {
            // Update existing index
            conn.execute(
                "UPDATE fts SET key_text = ?, content = ? WHERE rowid = ?",
                params![key, content_str.as_ref(), rowid],
            )?;
        } else {
            // Insert new FTS entry
            conn.execute(
                "INSERT INTO fts (key_text, content) VALUES (?, ?)",
                params![key, content_str.as_ref()],
            )?;
            let rowid = conn.last_insert_rowid();
            // Map rowid to key_id
            conn.execute(
                "INSERT INTO fts_keys (rowid, key_id, db, key) VALUES (?, ?, ?, ?)",
                params![rowid, key_id, self.selected_db, key],
            )?;
        }

        Ok(())
    }

    /// Remove a key from the FTS index (called on DEL)
    pub fn fts_deindex(&self, key: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get rowid from fts_keys
        let rowid: Option<i64> = conn
            .query_row(
                "SELECT rowid FROM fts_keys WHERE db = ? AND key = ? LIMIT 1",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .optional()?;

        if let Some(rowid) = rowid {
            // Delete from FTS (contentless, so just delete the metadata)
            conn.execute("DELETE FROM fts WHERE rowid = ?", params![rowid])?;
            conn.execute("DELETE FROM fts_keys WHERE rowid = ?", params![rowid])?;
        }

        Ok(())
    }

    /// Search FTS index
    pub fn fts_search(
        &self,
        query: &str,
        limit: Option<i64>,
        highlight: bool,
    ) -> Result<Vec<FtsResult>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let limit = limit.unwrap_or(10);

        let sql = if highlight {
            // Use highlight() function for snippets
            "SELECT fk.db, fk.key, s.value, bm25(fts) as rank,
                    highlight(fts, 1, '<b>', '</b>') as snippet
             FROM fts
             JOIN fts_keys fk ON fts.rowid = fk.rowid
             JOIN keys k ON fk.key_id = k.id
             JOIN strings s ON k.id = s.key_id
             WHERE fts MATCH ? AND fk.db = ?
             ORDER BY rank
             LIMIT ?"
        } else {
            "SELECT fk.db, fk.key, s.value, bm25(fts) as rank, NULL as snippet
             FROM fts
             JOIN fts_keys fk ON fts.rowid = fk.rowid
             JOIN keys k ON fk.key_id = k.id
             JOIN strings s ON k.id = s.key_id
             WHERE fts MATCH ? AND fk.db = ?
             ORDER BY rank
             LIMIT ?"
        };

        let mut stmt = conn.prepare(sql)?;
        let results: Vec<FtsResult> = stmt
            .query_map(params![query, self.selected_db, limit], |row| {
                let db: i32 = row.get(0)?;
                let key: String = row.get(1)?;
                let content: Vec<u8> = row.get(2)?;
                let rank: f64 = row.get(3)?;
                let snippet: Option<String> = row.get(4)?;
                let mut result = FtsResult::new(db, key, content, rank);
                result.snippet = snippet;
                Ok(result)
            })?
            .filter_map(|r| r.ok())
            .collect();

        Ok(results)
    }

    /// Reindex a specific key (force re-indexing)
    pub fn fts_reindex_key(&self, key: &str) -> Result<bool> {
        // Get current value
        let value = self.get(key)?;
        if let Some(v) = value {
            // Remove and re-add to FTS
            self.fts_deindex(key)?;
            // Temporarily force-enable for this operation
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

            // Get key_id
            let key_id: Option<i64> = conn
                .query_row(
                    "SELECT id FROM keys WHERE db = ? AND key = ? LIMIT 1",
                    params![self.selected_db, key],
                    |row| row.get(0),
                )
                .optional()?;

            if let Some(key_id) = key_id {
                let content_str = String::from_utf8_lossy(&v);
                conn.execute(
                    "INSERT INTO fts (key_text, content) VALUES (?, ?)",
                    params![key, content_str.as_ref()],
                )?;
                let rowid = conn.last_insert_rowid();
                conn.execute(
                    "INSERT INTO fts_keys (rowid, key_id, db, key) VALUES (?, ?, ?, ?)",
                    params![rowid, key_id, self.selected_db, key],
                )?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Get FTS statistics
    pub fn fts_info(&self) -> Result<FtsStats> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Count indexed keys in current database
        let indexed_keys: i64 = conn.query_row(
            "SELECT COUNT(*) FROM fts_keys WHERE db = ?",
            params![self.selected_db],
            |row| row.get(0),
        )?;

        // Get total tokens (approximate via FTS metadata if available)
        // FTS5 doesn't expose token count directly, so we estimate
        let total_tokens: i64 = 0; // Placeholder - would need custom implementation

        // Get storage bytes (approximate)
        let storage_bytes: i64 = conn
            .query_row(
                "SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);

        let mut stats = FtsStats::new(indexed_keys, total_tokens, storage_bytes);

        // Get all FTS configs for current db
        let mut stmt = conn.prepare(
            "SELECT id, level, target, enabled, created_at FROM fts_settings ORDER BY level, target"
        )?;
        let configs: Vec<crate::types::FtsConfig> = stmt
            .query_map([], |row| {
                let id: i64 = row.get(0)?;
                let level_str: String = row.get(1)?;
                let target: String = row.get(2)?;
                let enabled: bool = row.get(3)?;
                let created_at: i64 = row.get(4)?;

                let level = match level_str.as_str() {
                    "global" => FtsLevel::Global,
                    "database" => {
                        let db_num: i32 = target.parse().unwrap_or(0);
                        FtsLevel::Database(db_num)
                    }
                    "pattern" => FtsLevel::Pattern(target.clone()),
                    "key" => FtsLevel::Key,
                    _ => FtsLevel::Global,
                };

                Ok(crate::types::FtsConfig {
                    id,
                    level,
                    target,
                    enabled,
                    created_at,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();

        stats.configs = configs;
        Ok(stats)
    }

    // ============================================================================
    // RediSearch-Compatible Methods (Session 23)
    // ============================================================================

    /// Create a RediSearch-compatible index
    /// FT.CREATE index ON HASH|JSON PREFIX n prefix... SCHEMA field type...
    pub fn ft_create(
        &self,
        name: &str,
        on_type: crate::types::FtOnType,
        prefixes: &[&str],
        schema: &[crate::types::FtField],
    ) -> Result<()> {
        use crate::types::FtFieldType;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Check if index already exists
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM ft_indexes WHERE name = ? LIMIT 1",
                params![name],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);

        if exists {
            return Err(KvError::Other(format!("Index already exists: {}", name)));
        }

        // Serialize prefixes and schema to JSON
        let prefixes_json =
            serde_json::to_string(&prefixes.iter().map(|s| s.to_string()).collect::<Vec<_>>())
                .map_err(|e| KvError::Other(e.to_string()))?;

        let schema_json: Vec<serde_json::Value> = schema
            .iter()
            .map(|f| {
                let mut field_json = serde_json::json!({
                    "name": f.name,
                    "type": f.field_type.as_str(),
                    "sortable": f.sortable,
                    "noindex": f.noindex,
                    "nostem": f.nostem,
                    "weight": f.weight,
                    "separator": f.separator.to_string(),
                    "case_sensitive": f.case_sensitive,
                    "tokenizer": f.tokenizer.as_str(),
                });
                // Add vector_options if present (for VECTOR fields)
                if let Some(ref vo) = f.vector_options {
                    field_json["vector_options"] = serde_json::json!({
                        "algorithm": vo.algorithm.as_str(),
                        "dim": vo.dim,
                        "distance_metric": vo.distance_metric.as_str(),
                        "data_type": vo.data_type,
                    });
                }
                field_json
            })
            .collect();
        let schema_str =
            serde_json::to_string(&schema_json).map_err(|e| KvError::Other(e.to_string()))?;

        // Wrap index creation in a transaction for crash safety
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<()> {
            // Insert index definition
            conn.execute(
                "INSERT INTO ft_indexes (name, on_type, prefixes, schema, language, created_at)
                 VALUES (?, ?, ?, ?, 'english', ?)",
                params![
                    name,
                    on_type.as_str(),
                    prefixes_json,
                    schema_str,
                    Self::now_ms()
                ],
            )?;

            let index_id = conn.last_insert_rowid();

            // Create dynamic FTS5 table for this index's TEXT fields
            let text_fields: Vec<&crate::types::FtField> = schema
                .iter()
                .filter(|f| matches!(f.field_type, FtFieldType::Text))
                .collect();

            if !text_fields.is_empty() {
                // Create FTS5 table with columns for each TEXT field
                let columns: Vec<String> = text_fields.iter().map(|f| format!("\"{}\"", f.name)).collect();

                // Use the tokenizer from the first TEXT field (all TEXT fields in an index share the same tokenizer)
                let tokenizer_clause = text_fields[0].tokenizer.to_fts5_clause();

                let create_fts = format!(
                    "CREATE VIRTUAL TABLE IF NOT EXISTS fts_idx_{} USING fts5({}, content='', contentless_delete=1, {})",
                    index_id,
                    columns.join(", "),
                    tokenizer_clause
                );
                conn.execute(&create_fts, [])?;
            }

            Ok(())
        })();

        match result {
            Ok(()) => {
                conn.execute_batch("COMMIT")?;
                Ok(())
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// Index a document into all matching FTS5 indexes
    /// Supports both HASH and JSON document types
    /// Called automatically after HSET/JSON.SET updates a document
    pub fn ft_index_document(&self, key: &str, key_id: i64) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get the key type to determine how to extract fields
        let key_type: Option<i32> = conn
            .query_row(
                "SELECT type FROM keys WHERE id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?;

        let key_type = match key_type {
            Some(t) => t,
            None => return Ok(()), // Key doesn't exist
        };

        // Branch based on key type
        if key_type == KeyType::Hash as i32 {
            self.ft_index_hash_document(&conn, key, key_id)
        } else if key_type == KeyType::Json as i32 {
            self.ft_index_json_document(&conn, key, key_id)
        } else {
            // Other types don't support FTS indexing
            Ok(())
        }
    }

    /// Index a HASH document into matching FTS5 indexes
    fn ft_index_hash_document(&self, conn: &Connection, key: &str, key_id: i64) -> Result<()> {
        // Find all HASH indexes that match this key's prefix
        let mut stmt = conn.prepare(
            "SELECT id, prefixes, schema FROM ft_indexes WHERE on_type = 'HASH'"
        )?;

        let matching_indexes: Vec<(i64, Vec<String>, Vec<serde_json::Value>)> = stmt
            .query_map([], |row| {
                let id: i64 = row.get(0)?;
                let prefixes_json: String = row.get(1)?;
                let schema_json: String = row.get(2)?;
                Ok((id, prefixes_json, schema_json))
            })?
            .filter_map(|r| r.ok())
            .filter_map(|(id, prefixes_json, schema_json)| {
                let prefixes: Vec<String> = serde_json::from_str(&prefixes_json).ok()?;
                let schema: Vec<serde_json::Value> = serde_json::from_str(&schema_json).ok()?;
                // Check if key matches any prefix
                if prefixes.iter().any(|p| key.starts_with(p)) {
                    Some((id, prefixes, schema))
                } else {
                    None
                }
            })
            .collect();

        if matching_indexes.is_empty() {
            return Ok(());
        }

        // Get all hash fields for this key
        let mut fields_stmt = conn.prepare("SELECT field, value FROM hashes WHERE key_id = ?")?;
        let fields: HashMap<String, Vec<u8>> = fields_stmt
            .query_map(params![key_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        // Index into each matching FTS5 table
        for (index_id, _prefixes, schema_values) in matching_indexes {
            self.ft_index_into_fts5(
                conn, index_id, key_id, &schema_values,
                |field_name| {
                    fields
                        .get(field_name)
                        .and_then(|v| std::str::from_utf8(v).ok())
                        .unwrap_or("")
                        .to_string()
                },
                |field_name| {
                    fields.get(field_name).cloned()
                },
            )?;
        }

        Ok(())
    }

    /// Index a JSON document into matching FTS5 indexes
    fn ft_index_json_document(&self, conn: &Connection, key: &str, key_id: i64) -> Result<()> {
        // Find all JSON indexes that match this key's prefix
        let mut stmt = conn.prepare(
            "SELECT id, prefixes, schema FROM ft_indexes WHERE on_type = 'JSON'"
        )?;

        let matching_indexes: Vec<(i64, Vec<String>, Vec<serde_json::Value>)> = stmt
            .query_map([], |row| {
                let id: i64 = row.get(0)?;
                let prefixes_json: String = row.get(1)?;
                let schema_json: String = row.get(2)?;
                Ok((id, prefixes_json, schema_json))
            })?
            .filter_map(|r| r.ok())
            .filter_map(|(id, prefixes_json, schema_json)| {
                let prefixes: Vec<String> = serde_json::from_str(&prefixes_json).ok()?;
                let schema: Vec<serde_json::Value> = serde_json::from_str(&schema_json).ok()?;
                // Check if key matches any prefix
                if prefixes.iter().any(|p| key.starts_with(p)) {
                    Some((id, prefixes, schema))
                } else {
                    None
                }
            })
            .collect();

        if matching_indexes.is_empty() {
            return Ok(());
        }

        // Get the JSON document
        let doc_bytes: Vec<u8> = match conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
        {
            Some(bytes) => bytes,
            None => return Ok(()), // No document to index
        };

        let doc: JsonValue = match serde_json::from_slice(&doc_bytes) {
            Ok(v) => v,
            Err(_) => return Ok(()), // Invalid JSON, skip indexing
        };

        // Index into each matching FTS5 table
        for (index_id, _prefixes, schema_values) in matching_indexes {
            self.ft_index_into_fts5(
                conn, index_id, key_id, &schema_values,
                |field_name| {
                    // Field name is a JSONPath (e.g., "$.name" or "$.address.city")
                    // For JSON indexes, extract value using JSONPath
                    Self::extract_json_field_value(&doc, field_name)
                },
                |_field_name| None, // JSON documents use string-based vector values
            )?;
        }

        Ok(())
    }

    /// Extract a text value from a JSON document using a JSONPath field name
    fn extract_json_field_value(doc: &JsonValue, field_name: &str) -> String {
        // Normalize the path (field_name might be "$.name" or just "name")
        let normalized = Self::normalize_json_path(field_name);

        // Parse and query the path
        let json_path = match JsonPath::parse(&normalized) {
            Ok(p) => p,
            Err(_) => return String::new(),
        };

        let results = json_path.query(doc);

        if results.is_empty() {
            return String::new();
        }

        // Get the first result and convert to string
        if let Some(first) = results.iter().next() {
            match first {
                JsonValue::String(s) => s.clone(),
                JsonValue::Number(n) => n.to_string(),
                JsonValue::Bool(b) => b.to_string(),
                JsonValue::Null => String::new(),
                // For arrays/objects, serialize to JSON string
                other => serde_json::to_string(other).unwrap_or_default(),
            }
        } else {
            String::new()
        }
    }

    /// Common helper to index into an FTS5 table
    fn ft_index_into_fts5<F, G>(
        &self,
        conn: &Connection,
        index_id: i64,
        key_id: i64,
        schema_values: &[serde_json::Value],
        get_field_value: F,
        get_field_bytes: G,
    ) -> Result<()>
    where
        F: Fn(&str) -> String,
        G: Fn(&str) -> Option<Vec<u8>>,
    {
        // Parse schema to get TEXT field names
        let text_fields: Vec<String> = schema_values
            .iter()
            .filter_map(|v| {
                let name = v.get("name")?.as_str()?;
                let type_str = v.get("type")?.as_str()?;
                if type_str == "TEXT" {
                    Some(name.to_string())
                } else {
                    None
                }
            })
            .collect();

        // Index TEXT fields into FTS5 table (only if there are TEXT fields)
        if !text_fields.is_empty() {
            // Build column values for FTS5 insert
            let mut values: Vec<String> = Vec::new();
            for field_name in &text_fields {
                values.push(get_field_value(field_name));
            }

            // Use key_id as rowid for deterministic updates
            // First try to delete existing entry, then insert
            let delete_sql = format!("DELETE FROM fts_idx_{} WHERE rowid = ?", index_id);
            let _ = conn.execute(&delete_sql, params![key_id]);

            let columns: Vec<String> = text_fields.iter().map(|f| format!("\"{}\"", f)).collect();
            let placeholders: Vec<&str> = text_fields.iter().map(|_| "?").collect();
            let insert_sql = format!(
                "INSERT INTO fts_idx_{}(rowid, {}) VALUES (?, {})",
                index_id,
                columns.join(", "),
                placeholders.join(", ")
            );

            // Build params: rowid, then field values
            let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();
            params_vec.push(Box::new(key_id));
            for v in &values {
                params_vec.push(Box::new(v.clone()));
            }

            let params_refs: Vec<&dyn rusqlite::ToSql> = params_vec.iter().map(|b| b.as_ref()).collect();
            conn.execute(&insert_sql, params_refs.as_slice())?;
        }

        // Index VECTOR fields into ft_vector_fields table (always runs)
        let vector_fields: Vec<(String, u32)> = schema_values
            .iter()
            .filter_map(|v| {
                let name = v.get("name")?.as_str()?;
                let type_str = v.get("type")?.as_str()?;
                if type_str == "VECTOR" {
                    let dim = v.get("vector_options")
                        .and_then(|vo| vo.get("dim"))
                        .and_then(|d| d.as_u64())
                        .unwrap_or(0) as u32;
                    Some((name.to_string(), dim))
                } else {
                    None
                }
            })
            .collect();

        for (field_name, dim) in vector_fields {
            // Try raw bytes first (handles binary FP32 vectors from HSET)
            let parsed = if let Some(raw_bytes) = get_field_bytes(&field_name) {
                if raw_bytes.len() >= 4 && raw_bytes.len() % 4 == 0 {
                    // Valid binary FP32 vector
                    Some(Self::ft_bytes_to_embedding(&raw_bytes))
                } else {
                    // Not valid binary FP32, try string parsing
                    String::from_utf8(raw_bytes).ok().and_then(|s| Self::parse_vector_value(&s))
                }
            } else {
                // Fall back to string-based value (JSON documents)
                let value_str = get_field_value(&field_name);
                if value_str.is_empty() { None } else { Self::parse_vector_value(&value_str) }
            };

            if let Some(vec) = parsed {
                if dim > 0 && vec.len() != dim as usize {
                    continue; // Skip if dimensions don't match
                }
                let embedding = Self::ft_embedding_to_bytes(&vec);
                let dimensions = vec.len() as i64;

                // Delete existing entry, then insert
                conn.execute(
                    "DELETE FROM ft_vector_fields WHERE index_id = ? AND key_id = ? AND field_name = ?",
                    params![index_id, key_id, field_name],
                )?;
                conn.execute(
                    "INSERT INTO ft_vector_fields (index_id, key_id, field_name, embedding, dimensions) VALUES (?, ?, ?, ?, ?)",
                    params![index_id, key_id, field_name, embedding, dimensions],
                )?;
            }
        }

        Ok(())
    }

    /// Parse a vector value from a string (JSON array or comma-separated floats)
    fn parse_vector_value(value: &str) -> Option<Vec<f32>> {
        let value = value.trim();

        // Try JSON array first: [0.1, 0.2, 0.3]
        if value.starts_with('[') {
            if let Ok(vec) = serde_json::from_str::<Vec<f64>>(value) {
                return Some(vec.into_iter().map(|v| v as f32).collect());
            }
        }

        // Try comma-separated: 0.1,0.2,0.3
        let parts: Vec<f32> = value
            .split(',')
            .filter_map(|s| s.trim().parse::<f32>().ok())
            .collect();

        if !parts.is_empty() {
            Some(parts)
        } else {
            None
        }
    }

    /// Convert f32 vector to little-endian bytes (for FT.* commands)
    fn ft_embedding_to_bytes(vec: &[f32]) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(vec.len() * 4);
        for &v in vec {
            bytes.extend_from_slice(&v.to_le_bytes());
        }
        bytes
    }

    /// Convert little-endian bytes back to f32 vector (for FT.* commands)
    fn ft_bytes_to_embedding(bytes: &[u8]) -> Vec<f32> {
        bytes
            .chunks_exact(4)
            .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
            .collect()
    }

    /// Compute similarity between two vectors using the specified distance metric
    fn compute_vector_similarity(a: &[f32], b: &[f32], metric: &crate::types::FtDistanceMetric) -> f64 {
        use crate::types::FtDistanceMetric;

        if a.len() != b.len() || a.is_empty() {
            return 0.0;
        }

        match metric {
            FtDistanceMetric::Cosine => {
                let mut dot = 0.0f64;
                let mut norm_a = 0.0f64;
                let mut norm_b = 0.0f64;
                for i in 0..a.len() {
                    dot += (a[i] as f64) * (b[i] as f64);
                    norm_a += (a[i] as f64) * (a[i] as f64);
                    norm_b += (b[i] as f64) * (b[i] as f64);
                }
                let denom = norm_a.sqrt() * norm_b.sqrt();
                if denom > 0.0 {
                    dot / denom
                } else {
                    0.0
                }
            }
            FtDistanceMetric::L2 => {
                // Return negative L2 distance (so higher = more similar)
                let mut sum = 0.0f64;
                for i in 0..a.len() {
                    let diff = (a[i] as f64) - (b[i] as f64);
                    sum += diff * diff;
                }
                -sum.sqrt()
            }
            FtDistanceMetric::Ip => {
                // Inner product (higher = more similar)
                let mut dot = 0.0f64;
                for i in 0..a.len() {
                    dot += (a[i] as f64) * (b[i] as f64);
                }
                dot
            }
        }
    }

    /// Perform KNN vector similarity search
    /// Returns (key_id, similarity_score) pairs sorted by similarity (descending)
    fn ft_search_knn(
        &self,
        conn: &Connection,
        index_id: i64,
        field_name: &str,
        query_vec: &[f32],
        k: usize,
        distance_metric: &crate::types::FtDistanceMetric,
    ) -> Result<Vec<(i64, f64)>> {
        // Fetch all vectors for the given field in this index
        let mut stmt = conn.prepare(
            "SELECT key_id, embedding FROM ft_vector_fields WHERE index_id = ? AND field_name = ?"
        )?;

        let mut results: Vec<(i64, f64)> = stmt
            .query_map(params![index_id, field_name], |row| {
                let key_id: i64 = row.get(0)?;
                let embedding: Vec<u8> = row.get(1)?;
                Ok((key_id, embedding))
            })?
            .filter_map(|r| r.ok())
            .map(|(key_id, embedding)| {
                let stored_vec = Self::ft_bytes_to_embedding(&embedding);
                let score = Self::compute_vector_similarity(&stored_vec, query_vec, distance_metric);
                (key_id, score)
            })
            .collect();

        // Sort by similarity (descending - higher is better)
        results.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

        // Take top k results
        results.truncate(k);

        Ok(results)
    }

    /// Remove a document from all matching FTS5 indexes
    /// Called when a hash or JSON key is deleted
    pub fn ft_unindex_document(&self, key: &str, key_id: i64) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Find all indexes (HASH or JSON) that match this key's prefix
        let mut stmt = conn.prepare(
            "SELECT id, prefixes FROM ft_indexes WHERE on_type IN ('HASH', 'JSON')"
        )?;

        let matching_index_ids: Vec<i64> = stmt
            .query_map([], |row| {
                let id: i64 = row.get(0)?;
                let prefixes_json: String = row.get(1)?;
                Ok((id, prefixes_json))
            })?
            .filter_map(|r| r.ok())
            .filter_map(|(id, prefixes_json)| {
                let prefixes: Vec<String> = serde_json::from_str(&prefixes_json).ok()?;
                if prefixes.iter().any(|p| key.starts_with(p)) {
                    Some(id)
                } else {
                    None
                }
            })
            .collect();

        // Delete from each matching FTS5 table and vector fields table
        for index_id in &matching_index_ids {
            let delete_sql = format!("DELETE FROM fts_idx_{} WHERE rowid = ?", index_id);
            let _ = conn.execute(&delete_sql, params![key_id]);
        }

        // Also delete from ft_vector_fields (using key_id directly)
        conn.execute(
            "DELETE FROM ft_vector_fields WHERE key_id = ?",
            params![key_id],
        )?;

        Ok(())
    }

    /// Drop a RediSearch index
    /// FT.DROPINDEX index [DD]
    pub fn ft_dropindex(&self, name: &str, delete_docs: bool) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get index ID
        let index_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM ft_indexes WHERE name = ? LIMIT 1",
                params![name],
                |row| row.get(0),
            )
            .optional()?;

        let index_id = match index_id {
            Some(id) => id,
            None => return Ok(false),
        };

        // Drop the dynamic FTS5 table if it exists
        let drop_fts = format!("DROP TABLE IF EXISTS fts_idx_{}", index_id);
        conn.execute(&drop_fts, [])?;

        // Delete indexed docs if DD flag is set
        if delete_docs {
            // Get all keys that were indexed
            let mut stmt = conn.prepare(
                "SELECT k.key FROM ft_indexed_docs d
                 JOIN keys k ON d.key_id = k.id
                 WHERE d.index_id = ?",
            )?;
            let keys: Vec<String> = stmt
                .query_map(params![index_id], |row| row.get(0))?
                .filter_map(|r| r.ok())
                .collect();

            // Delete the keys
            for key in &keys {
                self.del(&[key.as_str()])?;
            }
        }

        // Delete index (cascade deletes ft_indexed_docs, ft_numeric_fields, ft_tag_fields)
        conn.execute("DELETE FROM ft_indexes WHERE id = ?", params![index_id])?;

        Ok(true)
    }

    /// List all RediSearch indexes
    /// FT._LIST
    pub fn ft_list(&self) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let mut stmt = conn.prepare("SELECT name FROM ft_indexes ORDER BY name")?;
        let names: Vec<String> = stmt
            .query_map([], |row| row.get(0))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(names)
    }

    /// Get info about a RediSearch index
    /// FT.INFO index
    pub fn ft_info(&self, name: &str) -> Result<Option<crate::types::FtIndexInfo>> {
        use crate::types::{FtField, FtFieldType, FtIndexInfo, FtOnType};

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get index definition
        let result: Option<(i64, String, String, String, String, i64)> = conn
            .query_row(
                "SELECT id, name, on_type, prefixes, schema, created_at
                 FROM ft_indexes WHERE name = ? LIMIT 1",
                params![name],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .optional()?;

        let (index_id, index_name, on_type_str, prefixes_json, schema_json, _created_at) =
            match result {
                Some(r) => r,
                None => return Ok(None),
            };

        // Parse on_type
        let on_type = FtOnType::from_str(&on_type_str).unwrap_or(FtOnType::Hash);

        // Parse prefixes
        let prefixes: Vec<String> = serde_json::from_str(&prefixes_json).unwrap_or_default();

        // Parse schema
        let schema_values: Vec<serde_json::Value> =
            serde_json::from_str(&schema_json).unwrap_or_default();
        let schema: Vec<FtField> = schema_values
            .iter()
            .filter_map(|v| {
                let name = v.get("name")?.as_str()?;
                let type_str = v.get("type")?.as_str()?;
                let field_type = FtFieldType::from_str(type_str)?;
                let mut field = FtField::new(name, field_type);
                if let Some(sortable) = v.get("sortable").and_then(|v| v.as_bool()) {
                    field.sortable = sortable;
                }
                if let Some(noindex) = v.get("noindex").and_then(|v| v.as_bool()) {
                    field.noindex = noindex;
                }
                if let Some(nostem) = v.get("nostem").and_then(|v| v.as_bool()) {
                    field.nostem = nostem;
                }
                if let Some(weight) = v.get("weight").and_then(|v| v.as_f64()) {
                    field.weight = weight;
                }
                if let Some(sep) = v
                    .get("separator")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.chars().next())
                {
                    field.separator = sep;
                }
                if let Some(case_sensitive) = v.get("case_sensitive").and_then(|v| v.as_bool()) {
                    field.case_sensitive = case_sensitive;
                }
                Some(field)
            })
            .collect();

        // Count indexed documents
        let num_docs: i64 = conn.query_row(
            "SELECT COUNT(*) FROM ft_indexed_docs WHERE index_id = ?",
            params![index_id],
            |row| row.get(0),
        )?;

        // Get max doc ID
        let max_doc_id: i64 = conn.query_row(
            "SELECT COALESCE(MAX(id), 0) FROM ft_indexed_docs WHERE index_id = ?",
            params![index_id],
            |row| row.get(0),
        )?;

        Ok(Some(FtIndexInfo {
            name: index_name,
            on_type,
            prefixes,
            schema,
            num_docs,
            num_terms: 0,   // Would need FTS5 vocab query
            num_records: 0, // Would need FTS5 metadata
            inverted_sz_mb: 0.0,
            total_inverted_index_blocks: 0,
            max_doc_id,
        }))
    }

    /// Add a field to an existing index
    /// FT.ALTER index SCHEMA ADD field type [options...]
    pub fn ft_alter(&self, name: &str, field: crate::types::FtField) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get index
        let result: Option<(i64, String)> = conn
            .query_row(
                "SELECT id, schema FROM ft_indexes WHERE name = ? LIMIT 1",
                params![name],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;

        let (index_id, schema_json) = match result {
            Some(r) => r,
            None => return Err(KvError::Other(format!("Unknown index: {}", name))),
        };

        // Parse existing schema
        let mut schema_values: Vec<serde_json::Value> =
            serde_json::from_str(&schema_json).unwrap_or_default();

        // Check if field already exists
        let field_exists = schema_values
            .iter()
            .any(|v| v.get("name").and_then(|n| n.as_str()) == Some(&field.name));

        if field_exists {
            return Err(KvError::Other(format!(
                "Field already exists: {}",
                field.name
            )));
        }

        // Add new field to schema
        schema_values.push(serde_json::json!({
            "name": field.name,
            "type": field.field_type.as_str(),
            "sortable": field.sortable,
            "noindex": field.noindex,
            "nostem": field.nostem,
            "weight": field.weight,
            "separator": field.separator.to_string(),
            "case_sensitive": field.case_sensitive,
        }));

        let new_schema_json =
            serde_json::to_string(&schema_values).map_err(|e| KvError::Other(e.to_string()))?;

        // Update index schema
        conn.execute(
            "UPDATE ft_indexes SET schema = ? WHERE id = ?",
            params![new_schema_json, index_id],
        )?;

        // If it's a TEXT field, we need to alter the FTS5 table (SQLite limitation: can't easily add columns to FTS5)
        // For now, we'll need to recreate the index or handle this differently
        // This is a known limitation of FTS5

        Ok(())
    }

    /// Add or update an alias for an index
    /// FT.ALIASADD alias index
    pub fn ft_aliasadd(&self, alias: &str, index_name: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get index ID
        let index_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM ft_indexes WHERE name = ? LIMIT 1",
                params![index_name],
                |row| row.get(0),
            )
            .optional()?;

        let index_id = match index_id {
            Some(id) => id,
            None => return Err(KvError::Other(format!("Unknown index: {}", index_name))),
        };

        conn.execute(
            "INSERT OR REPLACE INTO ft_aliases (alias, index_id) VALUES (?, ?)",
            params![alias, index_id],
        )?;

        Ok(())
    }

    /// Delete an alias
    /// FT.ALIASDEL alias
    pub fn ft_aliasdel(&self, alias: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute("DELETE FROM ft_aliases WHERE alias = ?", params![alias])?;
        Ok(conn.changes() > 0)
    }

    /// Update an alias to point to a different index
    /// FT.ALIASUPDATE alias index
    pub fn ft_aliasupdate(&self, alias: &str, index_name: &str) -> Result<()> {
        // Same as aliasadd (INSERT OR REPLACE)
        self.ft_aliasadd(alias, index_name)
    }

    /// Add a synonym group
    /// FT.SYNUPDATE index group_id term...
    pub fn ft_synupdate(&self, index_name: &str, group_id: &str, terms: &[&str]) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get index ID
        let index_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM ft_indexes WHERE name = ? LIMIT 1",
                params![index_name],
                |row| row.get(0),
            )
            .optional()?;

        let index_id = match index_id {
            Some(id) => id,
            None => return Err(KvError::Other(format!("Unknown index: {}", index_name))),
        };

        // Insert terms
        for term in terms {
            conn.execute(
                "INSERT OR IGNORE INTO ft_synonyms (index_id, group_id, term) VALUES (?, ?, ?)",
                params![index_id, group_id, term],
            )?;
        }

        Ok(())
    }

    /// Dump all synonym groups for an index
    /// FT.SYNDUMP index
    pub fn ft_syndump(&self, index_name: &str) -> Result<Vec<(String, Vec<String>)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get index ID
        let index_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM ft_indexes WHERE name = ? LIMIT 1",
                params![index_name],
                |row| row.get(0),
            )
            .optional()?;

        let index_id = match index_id {
            Some(id) => id,
            None => return Err(KvError::Other(format!("Unknown index: {}", index_name))),
        };

        // Get all synonyms grouped by group_id
        let mut stmt = conn.prepare(
            "SELECT group_id, term FROM ft_synonyms WHERE index_id = ? ORDER BY group_id, term",
        )?;

        let rows: Vec<(String, String)> = stmt
            .query_map(params![index_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        // Group by group_id
        let mut result: Vec<(String, Vec<String>)> = Vec::new();
        let mut current_group: Option<String> = None;
        let mut current_terms: Vec<String> = Vec::new();

        for (group_id, term) in rows {
            if Some(&group_id) != current_group.as_ref() {
                if let Some(g) = current_group.take() {
                    result.push((g, std::mem::take(&mut current_terms)));
                }
                current_group = Some(group_id);
            }
            current_terms.push(term);
        }

        if let Some(g) = current_group {
            result.push((g, current_terms));
        }

        Ok(result)
    }

    /// Add a suggestion to an autocomplete dictionary
    /// FT.SUGADD key string score [PAYLOAD payload]
    pub fn ft_sugadd(
        &self,
        key: &str,
        string: &str,
        score: f64,
        payload: Option<&str>,
    ) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        conn.execute(
            "INSERT OR REPLACE INTO ft_suggestions (key, string, score, payload) VALUES (?, ?, ?, ?)",
            params![key, string, score, payload],
        )?;

        // Return total count for this key
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM ft_suggestions WHERE key = ?",
            params![key],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// Get suggestions from an autocomplete dictionary
    /// FT.SUGGET key prefix [FUZZY] [WITHSCORES] [WITHPAYLOADS] [MAX n]
    pub fn ft_sugget(
        &self,
        key: &str,
        prefix: &str,
        fuzzy: bool,
        max: i64,
    ) -> Result<Vec<crate::types::FtSuggestion>> {
        use crate::types::FtSuggestion;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // For fuzzy matching, we'd need trigrams or Levenshtein distance
        // For now, implement prefix matching
        let pattern = if fuzzy {
            format!("%{}%", prefix) // Simple contains for fuzzy
        } else {
            format!("{}%", prefix) // Prefix match
        };

        let mut stmt = conn.prepare(
            "SELECT string, score, payload FROM ft_suggestions
             WHERE key = ? AND string LIKE ?
             ORDER BY score DESC
             LIMIT ?",
        )?;

        let suggestions: Vec<FtSuggestion> = stmt
            .query_map(params![key, pattern, max], |row| {
                Ok(FtSuggestion {
                    string: row.get(0)?,
                    score: row.get(1)?,
                    payload: row.get(2)?,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();

        Ok(suggestions)
    }

    /// Delete a suggestion from an autocomplete dictionary
    /// FT.SUGDEL key string
    pub fn ft_sugdel(&self, key: &str, string: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "DELETE FROM ft_suggestions WHERE key = ? AND string = ?",
            params![key, string],
        )?;
        Ok(conn.changes() > 0)
    }

    /// Get the size of an autocomplete dictionary
    /// FT.SUGLEN key
    pub fn ft_suglen(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM ft_suggestions WHERE key = ?",
            params![key],
            |row| row.get(0),
        )?;
        Ok(count)
    }

    /// Search a RediSearch index
    /// FT.SEARCH index query [NOCONTENT] [VERBATIM] [NOSTOPWORDS] [WITHSCORES]
    ///           [WITHPAYLOADS] [LIMIT offset num] [SORTBY field [ASC|DESC]]
    ///           [RETURN count field ...] [HIGHLIGHT] [SUMMARIZE]
    pub fn ft_search(
        &self,
        index_name: &str,
        query: &str,
        options: &crate::types::FtSearchOptions,
    ) -> Result<(i64, Vec<crate::types::FtSearchResult>)> {
        use crate::search::{parse_query, NumericBound};
        use crate::types::{FtField, FtFieldType, FtOnType, FtSearchResult};

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Resolve index name (could be an alias)
        let index_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM ft_indexes WHERE name = ? LIMIT 1",
                params![index_name],
                |row| row.get(0),
            )
            .optional()?;

        let index_id = match index_id {
            Some(id) => id,
            None => {
                // Try alias
                let alias_index_id: Option<i64> = conn
                    .query_row(
                        "SELECT index_id FROM ft_aliases WHERE alias = ? LIMIT 1",
                        params![index_name],
                        |row| row.get(0),
                    )
                    .optional()?;
                match alias_index_id {
                    Some(id) => id,
                    None => return Err(KvError::Other(format!("Unknown index: {}", index_name))),
                }
            }
        };

        // Get index definition
        let (on_type_str, prefixes_json, schema_json): (String, String, String) = conn.query_row(
            "SELECT on_type, prefixes, schema FROM ft_indexes WHERE id = ?",
            params![index_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;

        let on_type = FtOnType::from_str(&on_type_str).unwrap_or(FtOnType::Hash);
        let prefixes: Vec<String> = serde_json::from_str(&prefixes_json).unwrap_or_default();
        let schema_values: Vec<serde_json::Value> =
            serde_json::from_str(&schema_json).unwrap_or_default();

        // Parse schema to get field names and types
        let schema: Vec<FtField> = schema_values
            .iter()
            .filter_map(|v| {
                let name = v.get("name")?.as_str()?;
                let type_str = v.get("type")?.as_str()?;
                let field_type = FtFieldType::from_str(type_str)?;
                let mut field = FtField::new(name, field_type);
                if let Some(sortable) = v.get("sortable").and_then(|v| v.as_bool()) {
                    field.sortable = sortable;
                }
                if let Some(noindex) = v.get("noindex").and_then(|v| v.as_bool()) {
                    field.noindex = noindex;
                }
                if let Some(nostem) = v.get("nostem").and_then(|v| v.as_bool()) {
                    field.nostem = nostem;
                }
                if let Some(weight) = v.get("weight").and_then(|v| v.as_f64()) {
                    field.weight = weight;
                }
                Some(field)
            })
            .collect();

        // Get text field names for FTS5
        let text_fields: Vec<&str> = schema
            .iter()
            .filter(|f| matches!(f.field_type, FtFieldType::Text) && !f.noindex)
            .map(|f| f.name.as_str())
            .collect();

        // Parse the query
        let parsed = parse_query(query, options.verbatim)
            .map_err(|e| KvError::Other(format!("Query parse error: {}", e)))?;

        // Handle KNN vector similarity search
        if let Some(knn) = &parsed.knn {
            // Get the query vector from params
            let query_vec_bytes = options.params.get(&knn.param_name)
                .ok_or_else(|| KvError::Other(format!("Missing PARAMS value for '{}'", knn.param_name)))?;

            // Parse vector - could be raw bytes (f32 little-endian) or JSON array
            let query_vec: Vec<f32> = if query_vec_bytes.len() >= 4 && query_vec_bytes.len() % 4 == 0 {
                // Treat as raw f32 bytes
                Self::ft_bytes_to_embedding(query_vec_bytes)
            } else {
                // Try parsing as JSON or comma-separated string
                let s = String::from_utf8_lossy(query_vec_bytes);
                Self::parse_vector_value(&s)
                    .ok_or_else(|| KvError::Other("Invalid query vector format".to_string()))?
            };

            // Get distance metric from the schema's vector field
            let distance_metric = schema_values.iter()
                .filter_map(|v| {
                    let name = v.get("name")?.as_str()?;
                    if name == knn.field {
                        let metric_str = v.get("vector_options")
                            .and_then(|vo| vo.get("distance_metric"))
                            .and_then(|m| m.as_str())
                            .unwrap_or("COSINE");
                        crate::types::FtDistanceMetric::from_str(metric_str)
                    } else {
                        None
                    }
                })
                .next()
                .unwrap_or(crate::types::FtDistanceMetric::Cosine);

            // Perform KNN search
            let knn_results = self.ft_search_knn(&conn, index_id, &knn.field, &query_vec, knn.k as usize, &distance_metric)?;

            // Build FtSearchResult from KNN results
            let mut results: Vec<FtSearchResult> = Vec::new();
            for (key_id, score) in &knn_results {
                // Get key name
                let key_name: String = conn.query_row(
                    "SELECT key FROM keys WHERE id = ?",
                    params![key_id],
                    |row| row.get(0),
                )?;

                // Get fields if not NOCONTENT
                let fields: Vec<(String, Vec<u8>)> = if options.nocontent {
                    Vec::new()
                } else {
                    match on_type {
                        FtOnType::Hash => {
                            let mut stmt = conn.prepare("SELECT field, value FROM hashes WHERE key_id = ?")?;
                            let rows = stmt.query_map(params![key_id], |row| {
                                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
                            })?;
                            rows.filter_map(|r| r.ok()).collect()
                        }
                        FtOnType::Json => {
                            let doc_bytes: Option<Vec<u8>> = conn
                                .query_row(
                                    "SELECT value FROM json_values WHERE key_id = ?",
                                    params![key_id],
                                    |row| row.get(0),
                                )
                                .optional()?;
                            let mut fields_vec = Vec::new();
                            if let Some(doc_bytes) = doc_bytes {
                                if let Ok(doc_str) = String::from_utf8(doc_bytes) {
                                    fields_vec.push(("$".to_string(), doc_str.into_bytes()));
                                }
                            }
                            fields_vec
                        }
                    }
                };

                results.push(FtSearchResult {
                    key: key_name,
                    score: *score,
                    payload: None,
                    fields,
                });
            }

            let total = results.len() as i64;

            // Apply LIMIT
            let offset = options.limit_offset as usize;
            let num = options.limit_num as usize;
            let results: Vec<FtSearchResult> = results.into_iter().skip(offset).take(num).collect();

            return Ok((total, results));
        }

        // If there's an FTS query, execute it on the FTS5 table to get matching documents and BM25 scores
        let fts_results: Option<HashMap<i64, f64>> = if let Some(fts_query) = &parsed.fts_query {
            if !text_fields.is_empty() {
                let fts_table = format!("fts_idx_{}", index_id);
                // Query FTS5 with MATCH and get BM25 scores
                // bm25() returns negative values (more negative = better match), so we negate it
                let fts_sql = format!(
                    "SELECT rowid, -bm25({}) as score FROM {} WHERE {} MATCH ?",
                    fts_table, fts_table, fts_table
                );
                match conn.prepare(&fts_sql) {
                    Ok(mut stmt) => {
                        match stmt.query_map(params![fts_query], |row| {
                            Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?))
                        }) {
                            Ok(rows) => {
                                let results: HashMap<i64, f64> = rows
                                    .filter_map(|r| r.ok())
                                    .collect();
                                Some(results)
                            }
                            Err(_) => {
                                // FTS5 query syntax error or other issue, fall back to in-memory matching
                                None
                            }
                        }
                    }
                    Err(_) => {
                        // FTS5 table might not exist yet, fall back to in-memory matching
                        None
                    }
                }
            } else {
                None
            }
        } else {
            None
        };

        // Find matching keys with the index prefixes
        // Scan keys matching the prefixes with the appropriate type (HASH or JSON)
        let mut all_matching_keys: Vec<(i64, String)> = Vec::new();
        let db = self.selected_db;
        let now = Self::now_ms();

        // Determine the key type to search for based on the index type
        let key_type_code = match on_type {
            FtOnType::Hash => KeyType::Hash as i32,
            FtOnType::Json => KeyType::Json as i32,
        };

        for prefix in &prefixes {
            let like_pattern = format!("{}%", prefix.replace('%', "\\%").replace('_', "\\_"));
            let mut stmt = conn.prepare(
                "SELECT id, key FROM keys WHERE db = ? AND key LIKE ? ESCAPE '\\' AND type = ?
                 AND (expire_at IS NULL OR expire_at > ?)",
            )?;
            let rows = stmt.query_map(params![db, like_pattern, key_type_code, now], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                if let Ok((key_id, key_name)) = row {
                    all_matching_keys.push((key_id, key_name));
                }
            }
        }

        // If no matching keys, return empty
        if all_matching_keys.is_empty() {
            return Ok((0, Vec::new()));
        }

        // For each key, check if it matches the query
        let mut results: Vec<FtSearchResult> = Vec::new();

        for (key_id, key_name) in &all_matching_keys {
            // Get all fields for this document (hash or JSON)
            let fields: HashMap<String, Vec<u8>> = match on_type {
                FtOnType::Hash => {
                    let mut stmt = conn.prepare("SELECT field, value FROM hashes WHERE key_id = ?")?;
                    let field_rows = stmt.query_map(params![key_id], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
                    })?;

                    let mut fields_map: HashMap<String, Vec<u8>> = HashMap::new();
                    for row in field_rows {
                        if let Ok((field, value)) = row {
                            fields_map.insert(field, value);
                        }
                    }
                    fields_map
                }
                FtOnType::Json => {
                    // For JSON documents, read the document and extract field values using JSONPath
                    let doc_bytes: Option<Vec<u8>> = conn
                        .query_row(
                            "SELECT value FROM json_docs WHERE key_id = ?",
                            params![key_id],
                            |row| row.get(0),
                        )
                        .optional()?;

                    if let Some(doc_bytes) = doc_bytes {
                        if let Ok(doc) = serde_json::from_slice::<JsonValue>(&doc_bytes) {
                            // Extract all schema fields from JSON using JSONPath
                            let mut fields_map: HashMap<String, Vec<u8>> = HashMap::new();
                            for field in &schema {
                                let value = Self::extract_json_field_value(&doc, &field.name);
                                if !value.is_empty() {
                                    fields_map.insert(field.name.clone(), value.into_bytes());
                                }
                            }
                            fields_map
                        } else {
                            HashMap::new()
                        }
                    } else {
                        HashMap::new()
                    }
                }
            };

            // Check numeric filters
            let mut passes_numeric = true;
            for filter in &parsed.numeric_filters {
                if let Some(value_bytes) = fields.get(&filter.field) {
                    if let Ok(value_str) = std::str::from_utf8(value_bytes) {
                        if let Ok(value) = value_str.parse::<f64>() {
                            let min_ok = match &filter.min {
                                NumericBound::Inclusive(min) => value >= *min,
                                NumericBound::Exclusive(min) => value > *min,
                                NumericBound::Unbounded => true,
                            };
                            let max_ok = match &filter.max {
                                NumericBound::Inclusive(max) => value <= *max,
                                NumericBound::Exclusive(max) => value < *max,
                                NumericBound::Unbounded => true,
                            };
                            if !min_ok || !max_ok {
                                passes_numeric = false;
                                break;
                            }
                        } else {
                            passes_numeric = false;
                            break;
                        }
                    } else {
                        passes_numeric = false;
                        break;
                    }
                } else {
                    passes_numeric = false;
                    break;
                }
            }

            if !passes_numeric {
                continue;
            }

            // Check tag filters
            let mut passes_tag = true;
            for filter in &parsed.tag_filters {
                if let Some(value_bytes) = fields.get(&filter.field) {
                    if let Ok(value_str) = std::str::from_utf8(value_bytes) {
                        // Tags are comma-separated by default
                        let doc_tags: Vec<&str> = value_str.split(',').map(|s| s.trim()).collect();
                        let matches_any = filter
                            .tags
                            .iter()
                            .any(|t| doc_tags.iter().any(|dt| dt.eq_ignore_ascii_case(t)));
                        if !matches_any {
                            passes_tag = false;
                            break;
                        }
                    } else {
                        passes_tag = false;
                        break;
                    }
                } else {
                    passes_tag = false;
                    break;
                }
            }

            if !passes_tag {
                continue;
            }

            // Check text search using FTS5 results or in-memory fallback
            let mut passes_text = true;
            let mut score = 1.0;

            if let Some(fts_query) = &parsed.fts_query {
                if let Some(ref fts_map) = fts_results {
                    // Use FTS5 results - check if this document matched and get its BM25 score
                    if let Some(&fts_score) = fts_map.get(key_id) {
                        passes_text = true;
                        score = fts_score;
                    } else {
                        // Document not in FTS5 results - doesn't match the query
                        passes_text = false;
                    }
                } else {
                    // Fall back to in-memory text matching (FTS5 table might not exist)
                    let mut searchable_content = String::new();
                    for field_name in &text_fields {
                        if let Some(value_bytes) = fields.get(*field_name) {
                            if let Ok(value_str) = std::str::from_utf8(value_bytes) {
                                searchable_content.push_str(value_str);
                                searchable_content.push(' ');
                            }
                        }
                    }

                    passes_text = self.simple_text_match(&searchable_content, fts_query);
                    if passes_text {
                        score = self.calculate_simple_score(&searchable_content, fts_query);
                    }
                }
            }

            if !passes_text {
                continue;
            }

            // Build result
            let mut result = FtSearchResult::new(key_name.clone(), score);

            if !options.nocontent {
                // Determine which fields to return
                let fields_to_return: Vec<&String> = if options.return_fields.is_empty() {
                    fields.keys().collect()
                } else {
                    options
                        .return_fields
                        .iter()
                        .filter(|f| fields.contains_key(*f))
                        .collect()
                };

                // Extract search terms for highlighting/summarization
                let search_terms: Vec<String> = if options.highlight_tags.is_some()
                    || options.summarize_len.is_some()
                {
                    parsed
                        .fts_query
                        .as_ref()
                        .map(|q| self.extract_search_terms(q))
                        .unwrap_or_default()
                } else {
                    Vec::new()
                };

                for field_name in fields_to_return {
                    if let Some(value) = fields.get(field_name) {
                        let mut processed_value = value.clone();

                        // Try to convert to string for text processing
                        if let Ok(text) = std::str::from_utf8(value) {
                            let mut processed_text = text.to_string();

                            // Apply summarization if requested for this field
                            let should_summarize = options.summarize_len.is_some()
                                && (options.summarize_fields.is_empty()
                                    || options.summarize_fields.contains(field_name));

                            if should_summarize {
                                processed_text = self.apply_summarize(
                                    &processed_text,
                                    &search_terms,
                                    options.summarize_len.unwrap_or(20),
                                    options.summarize_frags.unwrap_or(3),
                                    options.summarize_separator.as_deref().unwrap_or("..."),
                                );
                            }

                            // Apply highlighting if requested for this field
                            let should_highlight = options.highlight_tags.is_some()
                                && (options.highlight_fields.is_empty()
                                    || options.highlight_fields.contains(field_name));

                            if should_highlight {
                                if let Some((open, close)) = &options.highlight_tags {
                                    processed_text =
                                        self.apply_highlight(&processed_text, &search_terms, open, close);
                                }
                            }

                            processed_value = processed_text.into_bytes();
                        }

                        result.fields.push((field_name.clone(), processed_value));
                    }
                }
            }

            results.push(result);
        }

        // Sort results
        if let Some((sort_field, ascending)) = &options.sortby {
            results.sort_by(|a, b| {
                let a_val = a
                    .fields
                    .iter()
                    .find(|(f, _)| f == sort_field)
                    .map(|(_, v)| v);
                let b_val = b
                    .fields
                    .iter()
                    .find(|(f, _)| f == sort_field)
                    .map(|(_, v)| v);

                let cmp = match (a_val, b_val) {
                    (Some(av), Some(bv)) => {
                        // Try numeric comparison first
                        let a_num = std::str::from_utf8(av)
                            .ok()
                            .and_then(|s| s.parse::<f64>().ok());
                        let b_num = std::str::from_utf8(bv)
                            .ok()
                            .and_then(|s| s.parse::<f64>().ok());
                        match (a_num, b_num) {
                            (Some(an), Some(bn)) => {
                                an.partial_cmp(&bn).unwrap_or(std::cmp::Ordering::Equal)
                            }
                            _ => av.cmp(bv),
                        }
                    }
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => std::cmp::Ordering::Equal,
                };

                if *ascending {
                    cmp
                } else {
                    cmp.reverse()
                }
            });
        } else if options.withscores {
            // Sort by score descending by default
            results.sort_by(|a, b| {
                b.score
                    .partial_cmp(&a.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
        }

        let total_count = results.len() as i64;

        // Apply pagination
        let offset = options.limit_offset as usize;
        let limit = options.limit_num as usize;
        let paginated: Vec<FtSearchResult> = results.into_iter().skip(offset).take(limit).collect();

        Ok((total_count, paginated))
    }

    /// Aggregate search results with GROUPBY, REDUCE, SORTBY, APPLY, FILTER
    /// FT.AGGREGATE index query [options]
    pub fn ft_aggregate(
        &self,
        index_name: &str,
        query: &str,
        options: &crate::types::FtAggregateOptions,
    ) -> Result<Vec<crate::types::FtAggregateRow>> {
        use crate::search::parse_query;
        use crate::types::{FtReduceFunction, FtAggregateRow};
        use std::collections::HashSet;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Resolve index name (could be an alias)
        let index_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM ft_indexes WHERE name = ? LIMIT 1",
                params![index_name],
                |row| row.get(0),
            )
            .optional()?;

        let index_id = match index_id {
            Some(id) => id,
            None => {
                let alias_index_id: Option<i64> = conn
                    .query_row(
                        "SELECT index_id FROM ft_aliases WHERE alias = ? LIMIT 1",
                        params![index_name],
                        |row| row.get(0),
                    )
                    .optional()?;
                match alias_index_id {
                    Some(id) => id,
                    None => return Err(KvError::Other(format!("Unknown index: {}", index_name))),
                }
            }
        };

        // Get index definition
        let (_on_type_str, prefixes_json, _schema_json): (String, String, String) = conn.query_row(
            "SELECT on_type, prefixes, schema FROM ft_indexes WHERE id = ?",
            params![index_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;

        let prefixes: Vec<String> = serde_json::from_str(&prefixes_json).unwrap_or_default();

        // Parse query and find matching documents (same as ft_search)
        let parsed = parse_query(query, false)
            .map_err(|e| KvError::Other(format!("Query parse error: {}", e)))?;

        // Find matching keys
        let db = self.selected_db;
        let now = Self::now_ms();
        let mut all_matching_keys: Vec<(i64, String)> = Vec::new();

        for prefix in &prefixes {
            let like_pattern = format!("{}%", prefix.replace('%', "\\%").replace('_', "\\_"));
            let mut stmt = conn.prepare(
                "SELECT id, key FROM keys WHERE db = ? AND key LIKE ? ESCAPE '\\' AND type = 2
                 AND (expire_at IS NULL OR expire_at > ?)",
            )?;
            let rows = stmt.query_map(params![db, like_pattern, now], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                if let Ok((key_id, key_name)) = row {
                    all_matching_keys.push((key_id, key_name));
                }
            }
        }

        if all_matching_keys.is_empty() {
            return Ok(Vec::new());
        }

        // Collect all documents that match the query with their fields
        let mut matching_docs: Vec<FtAggregateRow> = Vec::new();

        for (key_id, key_name) in &all_matching_keys {
            // Get all fields for this hash
            let mut stmt = conn.prepare("SELECT field, value FROM hashes WHERE key_id = ?")?;
            let field_rows = stmt.query_map(params![key_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?;

            let mut fields: HashMap<String, String> = HashMap::new();
            fields.insert("__key".to_string(), key_name.clone());

            for row in field_rows {
                if let Ok((field, value)) = row {
                    if let Ok(value_str) = std::str::from_utf8(&value) {
                        fields.insert(field, value_str.to_string());
                    }
                }
            }

            // Check if doc matches query (simplified - just check text matching)
            let matches = if let Some(fts_query) = parsed.fts_query.as_ref() {
                let text_content: String = fields.values().cloned().collect::<Vec<_>>().join(" ");
                self.simple_text_match(&text_content, fts_query)
            } else {
                true // No text query = match all
            };

            if matches {
                matching_docs.push(fields);
            }
        }

        // Apply GROUPBY if specified
        let mut result_rows: Vec<FtAggregateRow> = if let Some(group_by) = &options.group_by {
            // Group documents by the specified fields
            let mut groups: HashMap<Vec<String>, Vec<FtAggregateRow>> = HashMap::new();

            for doc in &matching_docs {
                let key: Vec<String> = group_by
                    .fields
                    .iter()
                    .map(|f| doc.get(f).cloned().unwrap_or_default())
                    .collect();

                groups.entry(key).or_default().push(doc.clone());
            }

            // Apply reducers to each group
            let mut rows = Vec::new();
            for (group_key, group_docs) in groups {
                let mut row = FtAggregateRow::new();

                // Add group fields
                for (i, field) in group_by.fields.iter().enumerate() {
                    row.insert(field.clone(), group_key.get(i).cloned().unwrap_or_default());
                }

                // Apply reducers
                for reducer in &group_by.reducers {
                    let result_name = reducer
                        .alias
                        .clone()
                        .unwrap_or_else(|| reducer.function.name().to_lowercase());

                    let value = match &reducer.function {
                        FtReduceFunction::Count => group_docs.len().to_string(),
                        FtReduceFunction::CountDistinct(field) => {
                            let distinct: HashSet<String> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).cloned())
                                .collect();
                            distinct.len().to_string()
                        }
                        FtReduceFunction::CountDistinctIsh(field) => {
                            // Same as COUNT_DISTINCT for simplicity
                            let distinct: HashSet<String> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).cloned())
                                .collect();
                            distinct.len().to_string()
                        }
                        FtReduceFunction::Sum(field) => {
                            let sum: f64 = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).and_then(|v| v.parse::<f64>().ok()))
                                .sum();
                            sum.to_string()
                        }
                        FtReduceFunction::Min(field) => {
                            let min = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).and_then(|v| v.parse::<f64>().ok()))
                                .fold(f64::INFINITY, f64::min);
                            if min.is_finite() {
                                min.to_string()
                            } else {
                                "".to_string()
                            }
                        }
                        FtReduceFunction::Max(field) => {
                            let max = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).and_then(|v| v.parse::<f64>().ok()))
                                .fold(f64::NEG_INFINITY, f64::max);
                            if max.is_finite() {
                                max.to_string()
                            } else {
                                "".to_string()
                            }
                        }
                        FtReduceFunction::Avg(field) => {
                            let values: Vec<f64> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).and_then(|v| v.parse::<f64>().ok()))
                                .collect();
                            if values.is_empty() {
                                "0".to_string()
                            } else {
                                (values.iter().sum::<f64>() / values.len() as f64).to_string()
                            }
                        }
                        FtReduceFunction::StdDev(field) => {
                            let values: Vec<f64> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).and_then(|v| v.parse::<f64>().ok()))
                                .collect();
                            if values.len() < 2 {
                                "0".to_string()
                            } else {
                                let mean = values.iter().sum::<f64>() / values.len() as f64;
                                let variance = values
                                    .iter()
                                    .map(|v| (v - mean).powi(2))
                                    .sum::<f64>()
                                    / (values.len() - 1) as f64;
                                variance.sqrt().to_string()
                            }
                        }
                        FtReduceFunction::ToList(field) => {
                            let list: Vec<String> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).cloned())
                                .collect();
                            format!("[{}]", list.join(","))
                        }
                        FtReduceFunction::FirstValue(field) => {
                            group_docs
                                .first()
                                .and_then(|d| d.get(field).cloned())
                                .unwrap_or_default()
                        }
                        FtReduceFunction::RandomSample(field, count) => {
                            let values: Vec<String> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).cloned())
                                .take(*count as usize)
                                .collect();
                            format!("[{}]", values.join(","))
                        }
                        FtReduceFunction::Quantile(field, _q) => {
                            // Simplified: just return median
                            let mut values: Vec<f64> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).and_then(|v| v.parse::<f64>().ok()))
                                .collect();
                            values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                            if values.is_empty() {
                                "0".to_string()
                            } else {
                                values[values.len() / 2].to_string()
                            }
                        }
                    };

                    row.insert(result_name, value);
                }

                rows.push(row);
            }
            rows
        } else {
            // No GROUPBY, just return individual documents
            matching_docs
        };

        // Apply APPLY expressions (add computed fields)
        if !options.applies.is_empty() {
            use crate::search::{parse_apply_expr, evaluate_apply_expr};

            for row in &mut result_rows {
                for apply in &options.applies {
                    match parse_apply_expr(&apply.expression) {
                        Ok(expr) => {
                            let value = evaluate_apply_expr(&expr, row);
                            row.insert(apply.alias.clone(), value.as_string());
                        }
                        Err(_) => {
                            // Invalid expression - insert empty value
                            row.insert(apply.alias.clone(), String::new());
                        }
                    }
                }
            }
        }

        // Apply FILTER expression (remove non-matching rows)
        if let Some(filter_expr_str) = &options.filter {
            use crate::search::{parse_filter_expr, evaluate_filter_expr};

            match parse_filter_expr(filter_expr_str) {
                Ok(filter_expr) => {
                    result_rows.retain(|row| evaluate_filter_expr(&filter_expr, row));
                }
                Err(_) => {
                    // Invalid filter - keep all rows (or could return error)
                }
            }
        }

        // Apply SORTBY
        if !options.sort_by.is_empty() {
            result_rows.sort_by(|a, b| {
                for (field, ascending) in &options.sort_by {
                    let a_val = a.get(field);
                    let b_val = b.get(field);

                    let cmp = match (a_val, b_val) {
                        (Some(av), Some(bv)) => {
                            let a_num = av.parse::<f64>().ok();
                            let b_num = bv.parse::<f64>().ok();
                            match (a_num, b_num) {
                                (Some(an), Some(bn)) => {
                                    an.partial_cmp(&bn).unwrap_or(std::cmp::Ordering::Equal)
                                }
                                _ => av.cmp(bv),
                            }
                        }
                        (Some(_), None) => std::cmp::Ordering::Less,
                        (None, Some(_)) => std::cmp::Ordering::Greater,
                        (None, None) => std::cmp::Ordering::Equal,
                    };

                    let ordered_cmp = if *ascending { cmp } else { cmp.reverse() };
                    if ordered_cmp != std::cmp::Ordering::Equal {
                        return ordered_cmp;
                    }
                }
                std::cmp::Ordering::Equal
            });

            // Apply MAX limit for sorting
            if let Some(max) = options.sort_max {
                result_rows.truncate(max as usize);
            }
        }

        // Apply LIMIT
        let offset = options.limit_offset as usize;
        let limit = options.limit_num as usize;
        let paginated: Vec<FtAggregateRow> = result_rows
            .into_iter()
            .skip(offset)
            .take(limit)
            .collect();

        Ok(paginated)
    }

    /// Simple in-memory text matching for FTS5 queries
    /// This is a fallback when documents are not indexed in FTS5
    fn simple_text_match(&self, content: &str, query: &str) -> bool {
        let content_lower = content.to_lowercase();

        // Simple parsing of FTS5 query patterns
        // Handle AND, OR, NOT, phrases, and prefixes

        // Remove parentheses for simple matching
        let query_clean = query.replace('(', " ").replace(')', " ").replace("\"", "");

        // Split into terms
        let terms: Vec<&str> = query_clean.split_whitespace().collect();

        let mut i = 0;
        let mut result = true;
        let mut current_op = "AND";

        while i < terms.len() {
            let term = terms[i];

            match term.to_uppercase().as_str() {
                "AND" => {
                    current_op = "AND";
                    i += 1;
                    continue;
                }
                "OR" => {
                    current_op = "OR";
                    i += 1;
                    continue;
                }
                "NOT" => {
                    i += 1;
                    if i < terms.len() {
                        let not_term = terms[i].to_lowercase();
                        let not_term_clean = not_term.trim_end_matches('*');
                        if not_term.ends_with('*') {
                            // Prefix NOT
                            if content_lower.contains(not_term_clean) {
                                return false;
                            }
                        } else if content_lower.contains(&not_term) {
                            return false;
                        }
                    }
                    i += 1;
                    continue;
                }
                _ => {}
            }

            // Handle field-scoped terms like "field":term
            let actual_term = if term.contains(':') {
                term.split(':').last().unwrap_or(term)
            } else {
                term
            };

            let term_lower = actual_term.to_lowercase();

            // Handle prefix search
            let matches = if term_lower.ends_with('*') {
                let prefix = term_lower.trim_end_matches('*');
                content_lower
                    .split_whitespace()
                    .any(|w| w.starts_with(prefix))
            } else {
                content_lower.contains(&term_lower)
            };

            match current_op {
                "AND" => result = result && matches,
                "OR" => result = result || matches,
                _ => result = result && matches,
            }

            current_op = "AND"; // Reset to default
            i += 1;
        }

        result
    }

    /// Calculate a simple relevance score based on term frequency
    fn calculate_simple_score(&self, content: &str, query: &str) -> f64 {
        let content_lower = content.to_lowercase();
        let words: Vec<&str> = content_lower.split_whitespace().collect();
        let word_count = words.len() as f64;

        if word_count == 0.0 {
            return 0.0;
        }

        // Extract terms from query (simplified)
        let query_clean = query
            .replace('(', " ")
            .replace(')', " ")
            .replace("\"", "")
            .to_lowercase();

        let terms: Vec<&str> = query_clean
            .split_whitespace()
            .filter(|t| {
                let upper = t.to_uppercase();
                upper != "AND" && upper != "OR" && upper != "NOT"
            })
            .collect();

        let mut total_freq = 0.0;
        for term in &terms {
            let term_clean = term.trim_end_matches('*');
            if term_clean.is_empty() {
                continue;
            }

            // Count occurrences
            let count = if term.ends_with('*') {
                words.iter().filter(|w| w.starts_with(term_clean)).count()
            } else {
                words.iter().filter(|w| **w == term_clean).count()
            };

            total_freq += count as f64;
        }

        // Simple TF score
        total_freq / word_count
    }

    /// Extract search terms from a query string for highlighting/summarizing
    fn extract_search_terms(&self, query: &str) -> Vec<String> {
        let query_clean = query
            .replace('(', " ")
            .replace(')', " ")
            .replace("\"", "")
            .to_lowercase();

        query_clean
            .split_whitespace()
            .filter(|t| {
                let upper = t.to_uppercase();
                upper != "AND" && upper != "OR" && upper != "NOT"
            })
            .map(|t| {
                // Handle field:term syntax
                if let Some(idx) = t.find(':') {
                    t[idx + 1..].trim_end_matches('*').to_string()
                } else {
                    t.trim_end_matches('*').to_string()
                }
            })
            .filter(|t| !t.is_empty())
            .collect()
    }

    /// Apply highlighting to text by wrapping matching terms in tags
    fn apply_highlight(&self, text: &str, terms: &[String], open_tag: &str, close_tag: &str) -> String {
        if terms.is_empty() {
            return text.to_string();
        }

        let mut result = String::with_capacity(text.len() * 2);
        let text_lower = text.to_lowercase();

        // Build a list of (start, end) positions to highlight
        let mut highlights: Vec<(usize, usize)> = Vec::new();

        for term in terms {
            let term_lower = term.to_lowercase();
            let mut start = 0;
            while let Some(pos) = text_lower[start..].find(&term_lower) {
                let abs_pos = start + pos;
                let end_pos = abs_pos + term.len();

                // Check word boundaries (simple check)
                let is_word_start = abs_pos == 0
                    || !text_lower.as_bytes().get(abs_pos.saturating_sub(1))
                        .map(|c| c.is_ascii_alphanumeric())
                        .unwrap_or(false);
                let is_word_end = end_pos >= text.len()
                    || !text_lower.as_bytes().get(end_pos)
                        .map(|c| c.is_ascii_alphanumeric())
                        .unwrap_or(false);

                if is_word_start && is_word_end {
                    highlights.push((abs_pos, end_pos));
                }
                start = abs_pos + 1;
                if start >= text_lower.len() {
                    break;
                }
            }
        }

        // Sort and merge overlapping highlights
        highlights.sort_by_key(|h| h.0);
        let merged = Self::merge_ranges(&highlights);

        // Apply highlights
        let mut last_end = 0;
        for (start, end) in merged {
            result.push_str(&text[last_end..start]);
            result.push_str(open_tag);
            result.push_str(&text[start..end]);
            result.push_str(close_tag);
            last_end = end;
        }
        result.push_str(&text[last_end..]);

        result
    }

    /// Merge overlapping ranges
    fn merge_ranges(ranges: &[(usize, usize)]) -> Vec<(usize, usize)> {
        if ranges.is_empty() {
            return Vec::new();
        }

        let mut merged = Vec::new();
        let mut current = ranges[0];

        for &(start, end) in &ranges[1..] {
            if start <= current.1 {
                // Overlapping, extend current
                current.1 = current.1.max(end);
            } else {
                merged.push(current);
                current = (start, end);
            }
        }
        merged.push(current);
        merged
    }

    /// Create summary snippets around matching terms
    fn apply_summarize(
        &self,
        text: &str,
        terms: &[String],
        frag_len: usize,
        num_frags: usize,
        separator: &str,
    ) -> String {
        if terms.is_empty() || text.is_empty() {
            // Return first frag_len words if no terms
            let words: Vec<&str> = text.split_whitespace().take(frag_len).collect();
            return words.join(" ");
        }

        let words: Vec<&str> = text.split_whitespace().collect();
        let words_lower: Vec<String> = words.iter().map(|w| w.to_lowercase()).collect();

        // Find positions of matching terms
        let mut match_positions: Vec<usize> = Vec::new();
        for (i, word) in words_lower.iter().enumerate() {
            for term in terms {
                if word.contains(&term.to_lowercase()) {
                    match_positions.push(i);
                    break;
                }
            }
        }

        if match_positions.is_empty() {
            // No matches, return first frag_len words
            let words: Vec<&str> = text.split_whitespace().take(frag_len).collect();
            return words.join(" ");
        }

        // Build fragments around match positions
        let mut fragments: Vec<String> = Vec::new();
        let mut used_positions: std::collections::HashSet<usize> = std::collections::HashSet::new();

        for &pos in &match_positions {
            if fragments.len() >= num_frags {
                break;
            }

            // Check if this position overlaps with already used
            let start = pos.saturating_sub(frag_len / 2);
            let end = (start + frag_len).min(words.len());

            // Check for overlap
            let overlaps = (start..end).any(|p| used_positions.contains(&p));
            if overlaps {
                continue;
            }

            // Mark positions as used
            for p in start..end {
                used_positions.insert(p);
            }

            // Build fragment
            let frag: String = words[start..end].join(" ");
            fragments.push(frag);
        }

        fragments.join(separator)
    }

    // ============================================================================
    // Redis 8 Vector Commands (V* commands) - Feature-gated
    // ============================================================================

    /// Helper: Create a new vector set key
    #[cfg(feature = "vectors")]
    fn create_vector_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let now = Self::now_ms();
        conn.execute(
            "INSERT INTO keys (db, key, type, created_at, updated_at, version) VALUES (?, ?, ?, ?, ?, 1)",
            params![self.selected_db, key, KeyType::VectorSet as i32, now, now],
        )?;
        Ok(conn.last_insert_rowid())
    }

    /// Helper: Get or create key_id for a vector set (with WrongType check)
    #[cfg(feature = "vectors")]
    pub(crate) fn get_or_create_vector_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let now = Self::now_ms();
        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ? AND key = ?",
            params![self.selected_db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                if let Some(exp) = expire_at {
                    if exp <= now {
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_vector_key(conn, key);
                    }
                }
                if key_type != KeyType::VectorSet as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_vector_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    /// Helper: Get vector set key_id if it exists (read-only, with WrongType check)
    #[cfg(feature = "vectors")]
    pub(crate) fn get_vector_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let now = Self::now_ms();
        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ? AND key = ?",
            params![self.selected_db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                if key_type != KeyType::VectorSet as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Helper: Get expected dimensions for a vector set (from first element)
    #[cfg(feature = "vectors")]
    pub(crate) fn get_vector_set_dimensions(&self, conn: &Connection, key_id: i64) -> Result<Option<i32>> {
        conn.query_row(
            "SELECT dimensions FROM vector_sets WHERE key_id = ? LIMIT 1",
            params![key_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(Into::into)
    }

}
