use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value as JsonValue;
use serde_json_path::JsonPath;

use super::Db;
use crate::error::{KvError, Result};
use crate::resp::RespValue;
use crate::types::KeyType;

impl Db {
    // ========================================================================
    // JSON Helpers (Session 51)
    // ========================================================================

    /// Normalize a path to JSONPath format.
    /// Supports: "$", ".", "$.foo.bar", ".foo.bar"
    pub(super) fn normalize_json_path(path: &str) -> String {
        let path = path.trim();
        if path.is_empty() || path == "$" || path == "." {
            return "$".to_string();
        }
        if path.starts_with("$.") {
            return path.to_string();
        }
        if path.starts_with('.') {
            return format!("${}", path);
        }
        // Assume it's a field name without prefix
        format!("$.{}", path)
    }

    /// Parse a JSONPath string, returning an error if invalid
    fn parse_json_path(path: &str) -> Result<JsonPath> {
        let normalized = Self::normalize_json_path(path);
        JsonPath::parse(&normalized).map_err(|_| KvError::SyntaxError)
    }

    fn create_json_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::Json as i32, now],
        )?;

        Ok(conn.last_insert_rowid())
    }

    fn get_or_create_json_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        // Check if key exists and is correct type
        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - delete and create new
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_json_key(conn, key);
                    }
                }
                // Check type
                if key_type != KeyType::Json as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_json_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    /// Helper to get JSON key_id if it exists and is not expired
    fn get_json_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                // Check type
                if key_type != KeyType::Json as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    // ========================================================================
    // JSON Commands (Session 51)
    // ========================================================================

    /// JSON.SET key path value [NX|XX] - set JSON value at path
    /// Returns Ok(true) if set, Ok(false) if NX/XX condition not met
    pub fn json_set(&self, key: &str, path: &str, value: &str, nx: bool, xx: bool) -> Result<bool> {
        // Parse the value as JSON
        let new_value: JsonValue = serde_json::from_str(value)
            .map_err(|_| KvError::SyntaxError)?;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let normalized_path = Self::normalize_json_path(path);

        // Check if key exists
        let existing_key_id = self.get_json_key_id(&conn, key)?;

        // Handle NX/XX conditions
        if nx && existing_key_id.is_some() && normalized_path == "$" {
            // NX: only set if key doesn't exist (for root path)
            // For root, check if doc exists
            if let Some(kid) = existing_key_id {
                let doc_exists: bool = conn
                    .query_row(
                        "SELECT 1 FROM json_docs WHERE key_id = ?1",
                        params![kid],
                        |_| Ok(true),
                    )
                    .unwrap_or(false);
                if doc_exists {
                    return Ok(false);
                }
            }
        }

        if xx && existing_key_id.is_none() {
            // XX: only set if key exists
            return Ok(false);
        }

        if normalized_path == "$" {
            // Setting root - replace entire document
            let key_id = self.get_or_create_json_key(&conn, key)?;
            let json_bytes = serde_json::to_vec(&new_value).map_err(|_| KvError::SyntaxError)?;

            conn.execute(
                "INSERT INTO json_docs (key_id, value) VALUES (?1, ?2)
                 ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
                params![key_id, json_bytes],
            )?;

            // Update timestamp
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;

            // Release connection and auto-index for FTS
            drop(conn);
            let _ = self.ft_index_document(key, key_id);

            return Ok(true);
        }

        // Setting nested path - need to get existing doc and modify it
        let key_id = match existing_key_id {
            Some(kid) => kid,
            None => {
                if xx {
                    return Ok(false);
                }
                // Create new key with empty object if setting nested path
                let kid = self.create_json_key(&conn, key)?;
                let empty_obj = serde_json::to_vec(&serde_json::json!({}))
                    .map_err(|_| KvError::SyntaxError)?;
                conn.execute(
                    "INSERT INTO json_docs (key_id, value) VALUES (?1, ?2)",
                    params![kid, empty_obj],
                )?;
                kid
            }
        };

        // Get existing document
        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .unwrap_or_else(|_| b"{}".to_vec());

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        // Set value at path
        // For now, support simple dot-notation paths like $.foo.bar
        if !Self::set_value_at_path(&mut doc, &normalized_path, new_value, nx)? {
            return Ok(false);
        }

        // Save updated document
        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        // Update timestamp
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(true)
    }

    /// Helper to set a value at a JSONPath
    fn set_value_at_path(doc: &mut JsonValue, path: &str, value: JsonValue, nx: bool) -> Result<bool> {
        if path == "$" {
            *doc = value;
            return Ok(true);
        }

        // Parse path like $.foo.bar or $.foo[0].bar
        let parts: Vec<&str> = path
            .trim_start_matches("$.")
            .split('.')
            .collect();

        let mut current = doc;
        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            // Handle array index like foo[0]
            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .entry(field_name)
                        .or_insert(JsonValue::Array(vec![]));
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;

                // Extend array if needed
                while arr.len() <= index {
                    arr.push(JsonValue::Null);
                }

                if is_last {
                    if nx && arr[index] != JsonValue::Null {
                        return Ok(false);
                    }
                    arr[index] = value;
                    return Ok(true);
                } else {
                    current = &mut arr[index];
                }
            } else {
                // Regular field
                if is_last {
                    let obj = current.as_object_mut().ok_or(KvError::WrongType)?;
                    if nx && obj.contains_key(*part) {
                        return Ok(false);
                    }
                    obj.insert(part.to_string(), value);
                    return Ok(true);
                } else {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .entry(*part)
                        .or_insert(JsonValue::Object(serde_json::Map::new()));
                }
            }
        }

        Ok(true)
    }

    /// JSON.GET key [path [path ...]] - get JSON value(s) at path(s)
    /// Returns the JSON value as a string, or None if key doesn't exist
    pub fn json_get(&self, key: &str, paths: &[&str]) -> Result<Option<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        // Get the document
        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;


        // If no paths specified, return entire document
        if paths.is_empty() {
            return Ok(Some(serde_json::to_string(&doc).map_err(|_| KvError::SyntaxError)?));
        }

        // Single path - return value directly
        if paths.len() == 1 {
            let normalized = Self::normalize_json_path(paths[0]);
            if normalized == "$" {
                return Ok(Some(serde_json::to_string(&doc).map_err(|_| KvError::SyntaxError)?));
            }

            let json_path = Self::parse_json_path(paths[0])?;
            let results = json_path.query(&doc);

            if results.is_empty() {
                return Ok(None);
            }

            // Return array of matches (JSONPath can match multiple values)
            if results.len() == 1 {
                if let Some(first) = results.iter().next() {
                    return Ok(Some(serde_json::to_string(first).map_err(|_| KvError::SyntaxError)?));
                }
            }

            let arr: Vec<JsonValue> = results.iter().map(|v| (*v).clone()).collect();
            return Ok(Some(serde_json::to_string(&arr).map_err(|_| KvError::SyntaxError)?));
        }

        // Multiple paths - return object with path -> value mapping
        let mut result = serde_json::Map::new();
        for path in paths {
            let normalized = Self::normalize_json_path(path);
            if normalized == "$" {
                result.insert(normalized, doc.clone());
            } else {
                let json_path = Self::parse_json_path(path)?;
                let matches = json_path.query(&doc);
                if !matches.is_empty() {
                    let arr: Vec<JsonValue> = matches.iter().map(|v| (*v).clone()).collect();
                    result.insert(normalized, JsonValue::Array(arr));
                }
            }
        }

        Ok(Some(serde_json::to_string(&JsonValue::Object(result)).map_err(|_| KvError::SyntaxError)?))
    }

    /// JSON.DEL key [path] - delete value at path (or entire key if no path)
    /// Returns the number of paths deleted
    pub fn json_del(&self, key: &str, path: Option<&str>) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(0),
        };

        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" || path.is_none() {
            // Delete entire key
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
            return Ok(1);
        }

        // Get existing document
        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        // Delete at path
        let deleted = Self::delete_at_path(&mut doc, &normalized)?;

        if deleted > 0 {
            // Save updated document
            let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
            conn.execute(
                "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
                params![updated_bytes, key_id],
            )?;

            // Update timestamp
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(deleted)
    }

    /// Helper to delete value at a JSONPath, returns count of deleted items
    fn delete_at_path(doc: &mut JsonValue, path: &str) -> Result<i64> {
        if path == "$" {
            return Ok(0); // Can't delete root with this helper
        }

        let parts: Vec<&str> = path
            .trim_start_matches("$.")
            .split('.')
            .collect();

        if parts.is_empty() {
            return Ok(0);
        }

        // Navigate to parent
        let mut current = doc;
        for part in &parts[..parts.len() - 1] {
            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                current = current
                    .as_array_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(index)
                    .ok_or(KvError::NotFound)?;
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;
            }
        }

        // Delete the last part
        // Safety: parts.is_empty() check above ensures this won't be None
        let Some(last_part) = parts.last() else {
            return Ok(0);
        };
        if let Some(bracket_pos) = last_part.find('[') {
            let field_name = &last_part[..bracket_pos];
            let index_str = &last_part[bracket_pos + 1..last_part.len() - 1];
            let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

            if !field_name.is_empty() {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(field_name)
                    .ok_or(KvError::NotFound)?;
            }

            let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
            if index < arr.len() {
                arr.remove(index);
                return Ok(1);
            }
        } else {
            let obj = current.as_object_mut().ok_or(KvError::WrongType)?;
            if obj.remove(*last_part).is_some() {
                return Ok(1);
            }
        }

        Ok(0)
    }

    /// JSON.TYPE key [path] - return the type of JSON value at path
    pub fn json_type(&self, key: &str, path: Option<&str>) -> Result<Option<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" {
            return Ok(Some(Self::json_value_type(&doc)));
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Ok(None);
        }

        if let Some(first) = results.iter().next() {
            Ok(Some(Self::json_value_type(first)))
        } else {
            Ok(None)
        }
    }

    /// Get the JSON type name for a value
    fn json_value_type(value: &JsonValue) -> String {
        match value {
            JsonValue::Null => "null".to_string(),
            JsonValue::Bool(_) => "boolean".to_string(),
            JsonValue::Number(n) => {
                if n.is_i64() || n.is_u64() {
                    "integer".to_string()
                } else {
                    "number".to_string()
                }
            }
            JsonValue::String(_) => "string".to_string(),
            JsonValue::Array(_) => "array".to_string(),
            JsonValue::Object(_) => "object".to_string(),
        }
    }

    /// JSON.MGET key [key ...] path - get same path from multiple keys
    /// Returns array of values (null for missing keys/paths)
    pub fn json_mget(&self, keys: &[&str], path: &str) -> Result<Vec<Option<String>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let normalized = Self::normalize_json_path(path);

        let mut results = Vec::with_capacity(keys.len());

        for key in keys {
            let key_id = match self.get_json_key_id(&conn, key)? {
                Some(kid) => kid,
                None => {
                    results.push(None);
                    continue;
                }
            };

            // Get the document
            let doc_bytes: Option<Vec<u8>> = conn
                .query_row(
                    "SELECT value FROM json_docs WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get(0),
                )
                .optional()?;

            let doc_bytes = match doc_bytes {
                Some(bytes) => bytes,
                None => {
                    results.push(None);
                    continue;
                }
            };

            let doc: JsonValue = match serde_json::from_slice(&doc_bytes) {
                Ok(v) => v,
                Err(_) => {
                    results.push(None);
                    continue;
                }
            };

    
            // Get value at path
            if normalized == "$" {
                results.push(Some(serde_json::to_string(&doc).unwrap_or_else(|_| "null".to_string())));
            } else {
                let json_path = match Self::parse_json_path(&normalized) {
                    Ok(jp) => jp,
                    Err(_) => {
                        results.push(None);
                        continue;
                    }
                };
                let matches = json_path.query(&doc);

                if matches.is_empty() {
                    results.push(None);
                } else if matches.len() == 1 {
                    if let Some(first) = matches.iter().next() {
                        results.push(Some(serde_json::to_string(first).unwrap_or_else(|_| "null".to_string())));
                    } else {
                        results.push(None);
                    }
                } else {
                    // Multiple matches - return as array
                    let arr: Vec<JsonValue> = matches.iter().map(|v| (*v).clone()).collect();
                    results.push(Some(serde_json::to_string(&arr).unwrap_or_else(|_| "null".to_string())));
                }
            }
        }

        Ok(results)
    }

    /// JSON.MSET key path value [key path value ...] - set multiple key/path/value triplets
    /// Returns Ok(()) on success
    pub fn json_mset(&self, triplets: &[(&str, &str, &str)]) -> Result<()> {
        if triplets.is_empty() {
            return Ok(());
        }

        // Use json_set for each triplet - it handles all the logic
        for (key, path, value) in triplets {
            self.json_set(key, path, value, false, false)?;
        }

        Ok(())
    }

    /// JSON.MERGE key path value - RFC 7386 JSON Merge Patch
    /// Merges a JSON value into the document at the specified path
    /// Returns Ok(true) on success
    pub fn json_merge(&self, key: &str, path: &str, value: &str) -> Result<bool> {
        let patch: JsonValue = serde_json::from_str(value)
            .map_err(|_| KvError::SyntaxError)?;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let normalized = Self::normalize_json_path(path);

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        // Get existing document
        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        if normalized == "$" {
            // Merge at root
            Self::merge_json(&mut doc, patch);
        } else {
            // Get value at path and merge
            let json_path = Self::parse_json_path(&normalized)?;
            let targets = json_path.query(&doc);

            if targets.is_empty() {
                return Err(KvError::NotFound);
            }

            // For merge, we need to modify in place - use set_value_at_path approach
            // Get the current value, merge with patch, then set it back
            if let Some(target) = targets.iter().next() {
                let mut merged = (*target).clone();
                Self::merge_json(&mut merged, patch);
                Self::set_value_at_path(&mut doc, &normalized, merged, false)?;
            }
        }

        // Save updated document
        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(true)
    }

    /// RFC 7386 JSON Merge Patch implementation
    fn merge_json(target: &mut JsonValue, patch: JsonValue) {
        match patch {
            JsonValue::Object(patch_obj) => {
                if !target.is_object() {
                    *target = JsonValue::Object(serde_json::Map::new());
                }
                // Safety: we just ensured target is an object above
                let Some(target_obj) = target.as_object_mut() else {
                    return;
                };
                for (key, value) in patch_obj {
                    if value.is_null() {
                        target_obj.remove(&key);
                    } else {
                        let entry = target_obj.entry(key).or_insert(JsonValue::Null);
                        Self::merge_json(entry, value);
                    }
                }
            }
            _ => {
                *target = patch;
            }
        }
    }

    /// JSON.CLEAR key [path] - clear container at path
    /// Clears arrays to [] and objects to {}
    /// Returns the number of values cleared
    pub fn json_clear(&self, key: &str, path: Option<&str>) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(0),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());
        let cleared = Self::clear_at_path(&mut doc, &normalized)?;

        if cleared > 0 {
            let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
            conn.execute(
                "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
                params![updated_bytes, key_id],
            )?;

            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;

            // Release connection and auto-index for FTS
            drop(conn);
            let _ = self.ft_index_document(key, key_id);
        }

        Ok(cleared)
    }

    /// Helper to clear value at path
    fn clear_at_path(doc: &mut JsonValue, path: &str) -> Result<i64> {
        if path == "$" {
            match doc {
                JsonValue::Array(arr) => {
                    if arr.is_empty() {
                        return Ok(0);
                    }
                    arr.clear();
                    Ok(1)
                }
                JsonValue::Object(obj) => {
                    if obj.is_empty() {
                        return Ok(0);
                    }
                    obj.clear();
                    Ok(1)
                }
                _ => Ok(0), // Non-containers can't be cleared
            }
        } else {
            // Navigate to the value and clear it
            let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
            let mut current = doc;

            for (i, part) in parts.iter().enumerate() {
                let is_last = i == parts.len() - 1;

                if let Some(bracket_pos) = part.find('[') {
                    let field_name = &part[..bracket_pos];
                    let index_str = &part[bracket_pos + 1..part.len() - 1];
                    let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                    if !field_name.is_empty() {
                        current = current
                            .as_object_mut()
                            .ok_or(KvError::WrongType)?
                            .get_mut(field_name)
                            .ok_or(KvError::NotFound)?;
                    }

                    let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                    current = arr.get_mut(index).ok_or(KvError::NotFound)?;

                    if is_last {
                        return Self::clear_at_path(current, "$");
                    }
                } else {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(*part)
                        .ok_or(KvError::NotFound)?;

                    if is_last {
                        return Self::clear_at_path(current, "$");
                    }
                }
            }
            Ok(0)
        }
    }

    /// JSON.TOGGLE key path - toggle boolean value at path
    /// Returns the new boolean values as JSON array
    pub fn json_toggle(&self, key: &str, path: &str) -> Result<Vec<bool>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = Self::normalize_json_path(path);
        let toggled = Self::toggle_at_path(&mut doc, &normalized)?;

        if !toggled.is_empty() {
            let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
            conn.execute(
                "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
                params![updated_bytes, key_id],
            )?;

            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;

            // Release connection and auto-index for FTS
            drop(conn);
            let _ = self.ft_index_document(key, key_id);
        }

        Ok(toggled)
    }

    /// Helper to toggle boolean at path
    fn toggle_at_path(doc: &mut JsonValue, path: &str) -> Result<Vec<bool>> {
        if path == "$" {
            if let JsonValue::Bool(b) = doc {
                *b = !*b;
                return Ok(vec![*b]);
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(index).ok_or(KvError::NotFound)?;

                if is_last {
                    if let JsonValue::Bool(b) = current {
                        *b = !*b;
                        return Ok(vec![*b]);
                    }
                    return Err(KvError::WrongType);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    if let JsonValue::Bool(b) = current {
                        *b = !*b;
                        return Ok(vec![*b]);
                    }
                    return Err(KvError::WrongType);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.NUMINCRBY key path value - increment number at path
    /// Returns the new value as a string
    pub fn json_numincrby(&self, key: &str, path: &str, increment: f64) -> Result<String> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = Self::normalize_json_path(path);
        let new_value = Self::numincrby_at_path(&mut doc, &normalized, increment)?;

        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(new_value)
    }

    /// Helper to increment number at path
    fn numincrby_at_path(doc: &mut JsonValue, path: &str, increment: f64) -> Result<String> {
        if path == "$" {
            if let JsonValue::Number(n) = doc {
                let current = n.as_f64().unwrap_or(0.0);
                let new_val = current + increment;
                // Try to keep as integer if possible
                if new_val.fract() == 0.0 && new_val >= i64::MIN as f64 && new_val <= i64::MAX as f64 {
                    *doc = JsonValue::Number(serde_json::Number::from(new_val as i64));
                    return Ok((new_val as i64).to_string());
                } else {
                    *doc = JsonValue::Number(
                        serde_json::Number::from_f64(new_val).ok_or(KvError::SyntaxError)?
                    );
                    return Ok(new_val.to_string());
                }
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::numincrby_at_path(current, "$", increment);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::numincrby_at_path(current, "$", increment);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.NUMMULTBY key path value - multiply number at path
    /// Returns the new value as a string
    pub fn json_nummultby(&self, key: &str, path: &str, multiplier: f64) -> Result<String> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = Self::normalize_json_path(path);
        let new_value = Self::nummultby_at_path(&mut doc, &normalized, multiplier)?;

        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(new_value)
    }

    /// Helper to multiply number at path
    fn nummultby_at_path(doc: &mut JsonValue, path: &str, multiplier: f64) -> Result<String> {
        if path == "$" {
            if let JsonValue::Number(n) = doc {
                let current = n.as_f64().unwrap_or(0.0);
                let new_val = current * multiplier;
                // Try to keep as integer if possible
                if new_val.fract() == 0.0 && new_val >= i64::MIN as f64 && new_val <= i64::MAX as f64 {
                    *doc = JsonValue::Number(serde_json::Number::from(new_val as i64));
                    return Ok((new_val as i64).to_string());
                } else {
                    *doc = JsonValue::Number(
                        serde_json::Number::from_f64(new_val).ok_or(KvError::SyntaxError)?
                    );
                    return Ok(new_val.to_string());
                }
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::nummultby_at_path(current, "$", multiplier);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::nummultby_at_path(current, "$", multiplier);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.STRAPPEND key [path] value - append string to JSON string at path
    /// Returns the new length of the string
    pub fn json_strappend(&self, key: &str, path: Option<&str>, value: &str) -> Result<i64> {
        // Value must be a JSON string (with quotes)
        let append_str: String = serde_json::from_str(value)
            .map_err(|_| KvError::SyntaxError)?;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());
        let new_len = Self::strappend_at_path(&mut doc, &normalized, &append_str)?;

        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(new_len)
    }

    /// Helper to append string at path
    fn strappend_at_path(doc: &mut JsonValue, path: &str, append: &str) -> Result<i64> {
        if path == "$" {
            if let JsonValue::String(s) = doc {
                s.push_str(append);
                return Ok(s.len() as i64);
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::strappend_at_path(current, "$", append);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::strappend_at_path(current, "$", append);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.STRLEN key [path] - get length of JSON string at path
    /// Returns the string length, or None if key/path doesn't exist
    pub fn json_strlen(&self, key: &str, path: Option<&str>) -> Result<Option<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;


        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" {
            if let JsonValue::String(s) = &doc {
                return Ok(Some(s.len() as i64));
            }
            return Err(KvError::WrongType);
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Ok(None);
        }

        if let Some(first) = results.iter().next() {
            if let JsonValue::String(s) = first {
                return Ok(Some(s.len() as i64));
            }
            return Err(KvError::WrongType);
        }

        Ok(None)
    }

    /// JSON.ARRAPPEND key path value [value ...] - append values to array at path
    /// Returns the new length of the array
    pub fn json_arrappend(&self, key: &str, path: &str, values: &[&str]) -> Result<i64> {
        if values.is_empty() {
            return Err(KvError::SyntaxError);
        }

        // Parse all values as JSON first
        let parsed_values: Vec<JsonValue> = values
            .iter()
            .map(|v| serde_json::from_str(v).map_err(|_| KvError::SyntaxError))
            .collect::<Result<Vec<_>>>()?;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = Self::normalize_json_path(path);
        let new_len = Self::arrappend_at_path(&mut doc, &normalized, &parsed_values)?;

        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(new_len)
    }

    /// Helper to append values to array at path
    fn arrappend_at_path(doc: &mut JsonValue, path: &str, values: &[JsonValue]) -> Result<i64> {
        if path == "$" {
            if let JsonValue::Array(arr) = doc {
                arr.extend(values.iter().cloned());
                return Ok(arr.len() as i64);
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrappend_at_path(current, "$", values);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrappend_at_path(current, "$", values);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.ARRINDEX key path value [start [stop]] - find index of value in array
    /// Returns the index of the first occurrence, or -1 if not found
    pub fn json_arrindex(
        &self,
        key: &str,
        path: &str,
        value: &str,
        start: Option<i64>,
        stop: Option<i64>,
    ) -> Result<i64> {
        let search_value: JsonValue = serde_json::from_str(value)
            .map_err(|_| KvError::SyntaxError)?;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;


        let normalized = Self::normalize_json_path(path);

        if normalized == "$" {
            if let JsonValue::Array(arr) = &doc {
                return Ok(Self::find_in_array(arr, &search_value, start, stop));
            }
            return Err(KvError::WrongType);
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Err(KvError::NotFound);
        }

        if let Some(first) = results.iter().next() {
            if let JsonValue::Array(arr) = first {
                return Ok(Self::find_in_array(arr, &search_value, start, stop));
            }
            return Err(KvError::WrongType);
        }

        Err(KvError::NotFound)
    }

    /// Helper to find value in array with start/stop bounds
    fn find_in_array(arr: &[JsonValue], value: &JsonValue, start: Option<i64>, stop: Option<i64>) -> i64 {
        let len = arr.len() as i64;
        if len == 0 {
            return -1;
        }

        // Normalize start index (negative means from end)
        let start_idx = match start {
            Some(s) if s < 0 => (len + s).max(0) as usize,
            Some(s) => s.min(len) as usize,
            None => 0,
        };

        // Normalize stop index (exclusive, 0 or negative means to end)
        let stop_idx = match stop {
            Some(s) if s <= 0 => len as usize,
            Some(s) => s.min(len) as usize,
            None => len as usize,
        };

        if start_idx >= stop_idx || start_idx >= arr.len() {
            return -1;
        }

        for (i, item) in arr[start_idx..stop_idx].iter().enumerate() {
            if item == value {
                return (start_idx + i) as i64;
            }
        }

        -1
    }

    /// JSON.ARRINSERT key path index value [value ...] - insert values at index
    /// Returns the new length of the array
    pub fn json_arrinsert(&self, key: &str, path: &str, index: i64, values: &[&str]) -> Result<i64> {
        if values.is_empty() {
            return Err(KvError::SyntaxError);
        }

        // Parse all values as JSON first
        let parsed_values: Vec<JsonValue> = values
            .iter()
            .map(|v| serde_json::from_str(v).map_err(|_| KvError::SyntaxError))
            .collect::<Result<Vec<_>>>()?;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = Self::normalize_json_path(path);
        let new_len = Self::arrinsert_at_path(&mut doc, &normalized, index, &parsed_values)?;

        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(new_len)
    }

    /// Helper to insert values at index in array
    fn arrinsert_at_path(doc: &mut JsonValue, path: &str, index: i64, values: &[JsonValue]) -> Result<i64> {
        if path == "$" {
            if let JsonValue::Array(arr) = doc {
                let len = arr.len() as i64;
                // Normalize index (negative means from end, -1 = before last element)
                let insert_idx = if index < 0 {
                    (len + index).max(0) as usize
                } else {
                    index.min(len) as usize
                };

                // Insert in reverse order to maintain order
                for (i, val) in values.iter().enumerate() {
                    arr.insert(insert_idx + i, val.clone());
                }
                return Ok(arr.len() as i64);
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let arr_index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(arr_index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrinsert_at_path(current, "$", index, values);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrinsert_at_path(current, "$", index, values);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.ARRLEN key [path] - get array length
    /// Returns the array length, or None if key/path doesn't exist
    pub fn json_arrlen(&self, key: &str, path: Option<&str>) -> Result<Option<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;


        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" {
            if let JsonValue::Array(arr) = &doc {
                return Ok(Some(arr.len() as i64));
            }
            return Err(KvError::WrongType);
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Ok(None);
        }

        if let Some(first) = results.iter().next() {
            if let JsonValue::Array(arr) = first {
                return Ok(Some(arr.len() as i64));
            }
            return Err(KvError::WrongType);
        }

        Ok(None)
    }

    /// JSON.ARRPOP key [path [index]] - pop element from array
    /// Returns the popped element as JSON string, or None if empty/not found
    pub fn json_arrpop(&self, key: &str, path: Option<&str>, index: Option<i64>) -> Result<Option<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());
        let pop_idx = index.unwrap_or(-1); // Default to last element

        let popped = Self::arrpop_at_path(&mut doc, &normalized, pop_idx)?;

        if popped.is_some() {
            let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
            conn.execute(
                "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
                params![updated_bytes, key_id],
            )?;

            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;

            // Release connection and auto-index for FTS
            drop(conn);
            let _ = self.ft_index_document(key, key_id);
        }

        Ok(popped)
    }

    /// Helper to pop element from array at path
    fn arrpop_at_path(doc: &mut JsonValue, path: &str, index: i64) -> Result<Option<String>> {
        if path == "$" {
            if let JsonValue::Array(arr) = doc {
                if arr.is_empty() {
                    return Ok(None);
                }
                let len = arr.len() as i64;
                // Normalize index (negative means from end)
                let pop_idx = if index < 0 {
                    (len + index).max(0) as usize
                } else {
                    index.min(len - 1) as usize
                };

                if pop_idx >= arr.len() {
                    return Ok(None);
                }

                let removed = arr.remove(pop_idx);
                return Ok(Some(serde_json::to_string(&removed).unwrap_or_default()));
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let arr_index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(arr_index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrpop_at_path(current, "$", index);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrpop_at_path(current, "$", index);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.ARRTRIM key path start stop - trim array to [start, stop] range (inclusive)
    /// Returns the new length of the array
    pub fn json_arrtrim(&self, key: &str, path: &str, start: i64, stop: i64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = Self::normalize_json_path(path);
        let new_len = Self::arrtrim_at_path(&mut doc, &normalized, start, stop)?;

        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(new_len)
    }

    /// Helper to trim array at path
    fn arrtrim_at_path(doc: &mut JsonValue, path: &str, start: i64, stop: i64) -> Result<i64> {
        if path == "$" {
            if let JsonValue::Array(arr) = doc {
                let len = arr.len() as i64;
                if len == 0 {
                    return Ok(0);
                }

                // Normalize indices (negative means from end)
                let start_idx = if start < 0 {
                    (len + start).max(0) as usize
                } else {
                    start.min(len) as usize
                };

                let stop_idx = if stop < 0 {
                    (len + stop + 1).max(0) as usize
                } else {
                    (stop + 1).min(len) as usize
                };

                // If start > stop or out of bounds, empty the array
                if start_idx >= stop_idx || start_idx >= arr.len() {
                    arr.clear();
                    return Ok(0);
                }

                // Keep only elements in range [start_idx, stop_idx)
                let kept: Vec<JsonValue> = arr.drain(start_idx..stop_idx).collect();
                arr.clear();
                arr.extend(kept);

                return Ok(arr.len() as i64);
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let arr_index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(arr_index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrtrim_at_path(current, "$", start, stop);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrtrim_at_path(current, "$", start, stop);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.OBJKEYS key [path] - get all keys of a JSON object
    /// Returns a list of keys, or None if key/path doesn't exist
    pub fn json_objkeys(&self, key: &str, path: Option<&str>) -> Result<Option<Vec<String>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;


        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" {
            if let JsonValue::Object(obj) = &doc {
                return Ok(Some(obj.keys().cloned().collect()));
            }
            return Err(KvError::WrongType);
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Ok(None);
        }

        if let Some(first) = results.iter().next() {
            if let JsonValue::Object(obj) = first {
                return Ok(Some(obj.keys().cloned().collect()));
            }
            return Err(KvError::WrongType);
        }

        Ok(None)
    }

    /// JSON.OBJLEN key [path] - get the number of keys in a JSON object
    /// Returns the count, or None if key/path doesn't exist
    pub fn json_objlen(&self, key: &str, path: Option<&str>) -> Result<Option<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;


        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" {
            if let JsonValue::Object(obj) = &doc {
                return Ok(Some(obj.len() as i64));
            }
            return Err(KvError::WrongType);
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Ok(None);
        }

        if let Some(first) = results.iter().next() {
            if let JsonValue::Object(obj) = first {
                return Ok(Some(obj.len() as i64));
            }
            return Err(KvError::WrongType);
        }

        Ok(None)
    }

    /// JSON.RESP key [path] - convert JSON value to RESP representation
    /// Returns the RESP representation of the JSON value at path
    pub fn json_resp(&self, key: &str, path: Option<&str>) -> Result<Option<RespValue>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" {
            return Ok(Some(json_value_to_resp(&doc)));
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Ok(None);
        }

        if let Some(first) = results.iter().next() {
            return Ok(Some(json_value_to_resp(first)));
        }

        Ok(None)
    }
}

/// Convert a JSON value to its RESP representation following Redis's JSON.RESP spec
pub fn json_value_to_resp(value: &JsonValue) -> RespValue {
    match value {
        JsonValue::Null => RespValue::null(),
        JsonValue::Bool(true) => RespValue::SimpleString("true".to_string()),
        JsonValue::Bool(false) => RespValue::SimpleString("false".to_string()),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                RespValue::Integer(i)
            } else {
                RespValue::BulkString(Some(n.to_string().into_bytes()))
            }
        }
        JsonValue::String(s) => RespValue::BulkString(Some(s.as_bytes().to_vec())),
        JsonValue::Array(arr) => {
            let mut items = Vec::with_capacity(arr.len() + 1);
            items.push(RespValue::BulkString(Some(b"[".to_vec())));
            for elem in arr {
                items.push(json_value_to_resp(elem));
            }
            RespValue::Array(Some(items))
        }
        JsonValue::Object(obj) => {
            let mut items = Vec::with_capacity(obj.len() * 2 + 1);
            items.push(RespValue::BulkString(Some(b"{".to_vec())));
            for (key, val) in obj {
                items.push(RespValue::BulkString(Some(key.as_bytes().to_vec())));
                items.push(json_value_to_resp(val));
            }
            RespValue::Array(Some(items))
        }
    }
}
